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
import { eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, environmentLeases, nativeRunFinalizations, toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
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

  async function begin(shippedWait = false) {
    looks.clear();
    commands.length = 0;
    subscribe("child_process", onCommand);
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", String(LOOK_MS));
    // One wait in the box is one long look. Keep it below SILENT_MS unless the case allows for the shipped wait.
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_WAIT_HOLD_MS", shippedWait ? undefined : "1000");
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
  const asking = (shippedWait = false) => {
    const from = Date.now();
    const timeout = shippedWait ? 45_000 : 15_000;
    return expect.poll(() => allLooks().filter(at => at > from).length, { timeout, message: "the bridge asks its box" }).toBeGreaterThan(1);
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

  boxIt("is silent after the first close of a warm session whose save is refused each time, and the close goes on being tried", async () => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 300, backoffMaxMs: 500 });
    await begin();
    await configure({ idleTimeoutMs: 15_000 });
    await firstTurn();
    const refused: number[] = [];
    t.provider.refuse = transfer => isSave(transfer) && refused.push(Date.now()) > 0;
    await expect.poll(() => refused.length, { timeout: 60_000 }).toBeGreaterThan(7);
    expect(allLooks().filter(at => at < refused[0]!).length, "it asked while the session was warm").toBeGreaterThan(5);
    expect(allLooks().filter(at => at > refused[1]!)).toEqual([]);
  }, 180_000);

  boxIt("comes back with the person's next message when a close failed and the box is still up", async () => {
    warmIdleCloseRetryTiming.retryMs = 10 * 60_000;
    await begin();
    await configure({ idleTimeoutMs: 15_000 });
    const first = await firstTurn();
    let refused = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++refused > 0;
    await expect.poll(() => refused, { timeout: 60_000 }).toBeGreaterThan(0);
    await silent();
    t.provider.refuse = () => false;
    await t.say("Check April too.");
    await t.drain();
    expect(await last(), (await last()).error ?? "").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(t.boxes.size).toBe(1);
    await silentTurn("Check May.");
    await asking();
    expect(await askGitHub()).toMatchObject({ status: 200 });
  }, 300_000);

  boxIt("is silent once a run is cancelled whose Runner does not answer: in a session's first turn", async () => {
    await begin();
    void t.wake().catch(() => undefined);
    await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBe(1);
    freezeRunner();
    await asking();
    void t.heartbeat.cancelRun((await last()).id, "A newer change replaced this run").catch(() => undefined);
    await silent();
    expect(frozen, "the Runner still does not answer").not.toEqual([]);
  }, 180_000);

  boxIt("is silent once a run is cancelled whose Runner does not answer: in a warm session", async () => {
    await begin();
    const first = await firstTurn();
    const run = await silentTurn("Check April too.");
    await asking();
    expect(await askGitHub(), "this run's bridge").toMatchObject({ status: 200 });
    void t.heartbeat.cancelRun(run.id, "A newer change replaced this run").catch(() => undefined);
    await silent();
    expect(frozen, "the Runner still does not answer").not.toEqual([]);
    signal("SIGCONT");
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs())[1]).toMatchObject({ nativeSessionId: first.nativeSessionId });
  }, 400_000);

  boxIt.each([
    ["at its start", (words: string) => silentTurn(words), false],
    ["in a turn", (words: string) => silentWork(words), false],
    ["in a turn with the shipped wait", (words: string) => silentWork(words), true],
  ])("sends the box no command once its run was lost to another controller: %s", async (_when, work, shippedWait) => {
    await begin(shippedWait);
    await firstTurn();
    const run = await work("Check April too.");
    await asking(shippedWait);
    const sent = commands.length;
    await t.db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerGeneration: 9, leaseOwner: "the other controller",
      leaseExpiresAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    // It learns of the loss when it next renews its claim or writes for the run. Until then it looks for requests, no more.
    // A normal 8 s look must not count as silence while the old controller still owns the bridge.
    await expect.poll(() => Date.now() - allLooks().at(-1)!, { timeout: shippedWait ? 90_000 : 40_000 })
      .toBeGreaterThan(shippedWait ? 12_000 : SILENT_MS);
    const lastLook = allLooks().at(-1)!;
    // Not when the lost execution comes back either.
    signal("SIGCONT");
    await t.heartbeat.drainActiveRunExecutions();
    expect(allLooks().at(-1)).toBe(lastLook);
    expect(commands.slice(sent).filter(({ line }) => !isLook(line)).map(({ line }) => line)).toEqual([]);
  }, 300_000);

  boxIt("sends the box no command when the lost execution comes back before it has learned of the loss", async () => {
    await begin();
    await firstTurn();
    const run = await silentWork("Check April too.");
    await asking();
    await t.db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerGeneration: 9, leaseOwner: "the other controller",
      leaseExpiresAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, run.id));
    const sent = commands.length;
    // No renewal has told it yet: the Runner's next words do, whose save is refused.
    signal("SIGCONT");
    await t.heartbeat.drainActiveRunExecutions();
    await silent();
    expect(commands.slice(sent).filter(({ line }) => !isLook(line)).map(({ line }) => line)).toEqual([]);
  }, 300_000);

  boxIt("is silent while the save of a session that ends with its run gets no answer", async () => {
    await begin();
    await configure({ lifecycleMode: "per_turn" });
    let saving = false, answer!: () => void;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    t.provider.refuse = async transfer => {
      if (!isSave(transfer)) return false;
      saving = true;
      await answered;
      return false;
    };
    const running = t.wake();
    try {
      await expect.poll(() => saving, { timeout: 60_000 }).toBe(true);
      await silent();
    } finally { answer(); }
    expect((await running).at(-1)).toMatchObject({ status: "succeeded" });
  }, 180_000);

  boxIt("is silent after a start that failed as its predecessor was put away", async () => {
    await begin();
    await firstTurn();
    let refused = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++refused > 0;
    await t.say("Check April too.", { refreshTools: true });
    await t.drain();
    expect(refused).toBeGreaterThan(0);
    expect((await t.runs())[1]).toMatchObject({ status: "failed", resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    await silent();
  }, 180_000);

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

  /** The save of the ended run's folder starts only after the waiting message's run was withheld for it. Under load the two
   * come in this order by themselves. */
  async function saveFolderAfterTheGate() {
    const later = 8_640_000_000_000, withheld = `exists (select 1 from heartbeat_runs r where r.error_code = 'execution_reconciliation_required'`;
    await t.db.execute(sql.raw(`create function folder_waits() returns trigger language plpgsql as $f$ begin
      if new.evidence#>>'{systemRecovery,state}' = 'scheduled' and not ${withheld} and r.company_id = new.company_id)
      then new.evidence := jsonb_set(new.evidence, '{systemRecovery,nextAttemptAt}', '${later}'::jsonb); end if; return new; end $f$`));
    await t.db.execute(sql.raw("create trigger folder_waits before insert or update on issue_recovery_actions for each row execute function folder_waits()"));
    return {
      goOn: () => t.db.execute(sql.raw(`update issue_recovery_actions a set evidence = jsonb_set(evidence, '{systemRecovery,nextAttemptAt}', '0'::jsonb)
        where evidence#>>'{systemRecovery,nextAttemptAt}' = '${later}' and ${withheld} and r.company_id = a.company_id)`)),
      over: () => t.db.execute(sql.raw("drop trigger folder_waits on issue_recovery_actions; drop function folder_waits()")),
    };
  }

  // With cross-process work the message's first run is not withheld here: withheld-message-permission has that case.
  boxIt.each([[false, false], [true, false], [false, true]])("lets the server's stop of the box through at its first try, and the waiting message starts (its first run withheld: %s, cross-process work: %s)", async (withheld, crossProcess) => {
    await begin();
    const folder = withheld ? await saveFolderAfterTheGate() : null;
    await firstTurn();
    // A server that begins in this mode waits for the plug-in's own worker process, which the stand-in does not have.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(crossProcess));
    const stops = watchStops();
    const run = await silentWork("Check April too.");
    await t.heartbeat.cancelRun(run.id, "A newer change replaced this run");
    expect((await t.runs()).at(-1)).toMatchObject({ id: run.id, status: "cancelled" });
    await t.say("Check May.");
    // The server makes the ended run's box due for a stop that keeps its files, and carries it out in its next sweep.
    await vi.waitFor(() => expect(Date.now() - allLooks().at(-1)!).toBeGreaterThan(STOP_MS), { timeout: 5_000 }).catch(() => undefined);
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id)))[0]!;
    expect(await prepareUnconfirmedSourceSandboxStop(t.db, await lease())).toMatchObject({ failureReason: "sandbox_stop_pending" });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(stops).toEqual([true]);
    expect((await lease()).metadata?.remoteExecutionTermination, "the stop's receipt").toMatchObject({ state: "stopped", runId: run.id });
    await expect.poll(async () => {
      await folder?.goOn();
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.resumeQueuedRuns();
      return [(await last()).status, await t.heard("Check May.")];
    },
      { timeout: 120_000, interval: 500 }).toEqual(["succeeded", 1]).finally(() => folder?.over());
    expect(stops).not.toContain(false);
    if (withheld) expect((await t.runs()).map(({ status, errorCode }) => errorCode ?? status))
      .toEqual(["succeeded", "cancelled", "execution_reconciliation_required", "succeeded"]);
  }, 300_000);
});
