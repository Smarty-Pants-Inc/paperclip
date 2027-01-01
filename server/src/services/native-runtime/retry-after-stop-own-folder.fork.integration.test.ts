// Fork: the company's Emergency STOP ends an agent at work, and after Resume somebody presses Retry. He goes on in the task's own
// folder, with the file that he had just written there, as he does after a new message.
// In a sandbox that file is nowhere else until the folder is saved. A Retry that comes before that waits for it. Real PostgreSQL, board
// routes, queue, workers, executor and Runner; the sandbox provider and the model are the stand-ins of refusing-sandbox-provider.fork.ts.
// On the server's own disk a task without a project has a folder with its own number. There it is the whole server, a process of its own,
// and everything goes through its HTTP routes; only the model is a stand-in.
import { randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, executionWorkspaces } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { emergencyButton, joinSplitServers, startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { company, nativeBinaries, runsOf, startServer, terminal, until, type Json, type Server } from "../../__tests__/helpers/moved-task-server.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { getCompanyStopStatus } from "../company-emergency-stop.js";
import { registerDbPluginWorkerManager } from "../plugin-worker-registry.js";
import { readSystemRecovery } from "../system-recovery-state.js";

describeEmbeddedPostgres("Retry after the company's Emergency STOP, in a sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("waits until his files are saved, and he goes on with them", async () => {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    const leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const board = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    }).use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager })).use(errorHandler);
    const button = emergencyButton(t.db, t.companyId, t.owner);
    let stopWorkers = async () => {};
    try {
      t.provider.reopenRecordedFolder = true;
      await t.say("Open the ledger.");
      await t.drain();
      await t.writeMonthOnNextTurn();
      await t.endlessTurns(true);
      const working = t.say("Check March.");
      await expect.poll(() => t.heard("Check March."), { timeout: 60_000 }).toBe(1);
      stopWorkers = await startServerWorkers({ ...t, settleNativeHolds: true });

      // From now on the provider hands out no file, as when it is overloaded.
      let handsOut = false;
      t.provider.refuse = ({ direction }) => direction === "out" && !handsOut;
      const cut = (await t.runs()).at(-1)!;
      await button("emergency-stop");
      await working;
      await t.endlessTurns(false);
      await expect.poll(async () => (await t.runs()).at(-1), { timeout: 60_000 }).toMatchObject({ id: cut.id, status: "cancelled" });
      await expect.poll(async () => (await getCompanyStopStatus(t.db, t.companyId)).verifiedStopped, { timeout: 150_000 }).toBe(true);
      await button("emergency-resume");
      const save = async () => readSystemRecovery((await t.holds()).find(hold => hold.evidence.runId === cut.id)?.evidence);
      await expect.poll(async () => { const now = await save(); return now?.state === "scheduled" && now.failure !== null; }, { timeout: 120_000 }).toBe(true);
      await expect.poll(async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState, { timeout: 120_000 }).toBe("ready");

      const pressed = await request(board).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: cut.id, idempotencyKey: randomUUID() });
      expect(pressed.body).toMatchObject({ accepted: true });
      const folders = () => t.db.select({ id: executionWorkspaces.id }).from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId));
      expect.soft({ runs: (await t.runs()).length, folders: (await folders()).length }, "nothing begins before").toEqual({ runs: 2, folders: 1 });
      handsOut = true;
      await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 240_000, interval: 500 }).toEqual(["succeeded", "cancelled", "succeeded"]);

      const [before, after] = (await t.runs()).slice(1).map(run => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace));
      const file = join(t.boxes.get(after!.providerLeaseId)!.outside(after!.remoteCwd), "month.txt");
      expect.soft(after!.workspaceId, "the task's own folder").toBe(before!.workspaceId);
      expect.soft(existsSync(file) && readFileSync(file, "utf8"), "the file of the turn that was cut").toBe("March");
      expect(await t.turns()).toHaveLength(3);
    } finally {
      t.provider.refuse = () => false;
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await stopWorkers();
      await t.db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null })
        .where(eq(companies.id, t.companyId));
      await leave();
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 600_000);
});

/** The model: at each turn it writes down its folder and the files in it. Where it finds WORK it leaves a file and works until it's stopped. */
function model(dir: string) {
  const command = join(dir, "codex");
  writeFileSync(command, `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, readdirSync, rmSync, writeFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)}, work = existsSync(dir + "/WORK");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state-" + process.pid + ".json", "--durable-turn-ids",
  ...(work ? ["--hold-turn"] : []), ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
child.stdout.pipe(process.stdout);
createInterface({ input: process.stdin }).on("line", line => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method === "turn/start") {
    const cwd = frame.params.cwd || process.cwd();
    const files = readdirSync(cwd);
    if (work) { writeFileSync(cwd + "/month.txt", "March"); rmSync(dir + "/WORK", { force: true }); }
    appendFileSync(dir + "/turns.jsonl", JSON.stringify({ cwd, files, work }) + "\\n");
  }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
  chmodSync(command, 0o755);
  return command;
}

describe.skipIf(!nativeBinaries)("Retry after the company's Emergency STOP, on the server's own disk", () => {
  let server: Server, dir: string;
  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), "retry-after-stop-"));
    server = await startServer({ PAPERCLIP_STOP_CODEX_COMMAND: model(dir) });
  }, 600_000);
  afterAll(async () => {
    await server?.stop();
    rmSync(dir, { recursive: true, force: true });
  }, 120_000);
  const turns = () => existsSync(join(dir, "turns.jsonl")) ? readFileSync(join(dir, "turns.jsonl"), "utf8").trim().split("\n")
    .map(line => JSON.parse(line) as { cwd: string; files: string[]; work: boolean }) : [];

  /** An agent writes a file and is stopped at work. Retry is pressed once the page offers it. His two turns. */
  async function stoppedAndRetried(cwd?: string) {
    const { api } = server;
    const c = await company(server, randomUUID().slice(0, 6), []);
    const agent = (await api<Json>("create agent", "POST", `/companies/${c.id}/agents`, { name: "Robin", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn", ...(cwd ? { cwd } : {}) },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })).id as string;
    await until("his setup", async () => !["paused", "pending_approval"].includes((await api<Json>("read agent", "GET", `/agents/${agent}`)).status));
    const before = turns().length;
    writeFileSync(join(dir, "WORK"), "");
    const task = (await api<Json>("create task", "POST", `/companies/${c.id}/issues`, { title: "Check March", assigneeAgentId: agent, status: "todo" })).id as string;
    const since = () => { const all = turns().slice(before); return all.slice(all.findIndex(turn => turn.work)); };
    await until("his file", async () => since()[0]?.work);
    const [cut] = await runsOf(server, c.id, task);
    await api("Emergency STOP", "POST", `/companies/${c.id}/emergency-stop`, { reason: "Made-up emergency" });
    await until("the company to stand still", async () => (await api<Json>("read the STOP", "GET", `/companies/${c.id}/stop-status`)).verifiedStopped);
    await api("Resume", "POST", `/companies/${c.id}/emergency-resume`, {});
    await until("Retry to be offered", async () => (await api<Json>("read task", "GET", `/issues/${task}`)).interruption?.canRetry === true);
    expect(await api<Json>("press Retry", "POST", `/issues/${task}/retry`, { observedRunId: cut!.id, idempotencyKey: randomUUID() })).toMatchObject({ accepted: true });
    await until("his next turn", async () => since().length > 1);
    await until("its end", async () => { const runs = await runsOf(server, c.id, task); return runs.length === 2 && terminal.includes(runs[1]!.status); });
    const [first, next] = since();
    return { first: first!, next: next! };
  }

  it("he goes on in the task's own folder, with his file", async () => {
    const { first, next } = await stoppedAndRetried();
    expect.soft(next.cwd).toBe(first.cwd);
    expect(next.files).toContain("month.txt");
  }, 480_000);

  it("a folder that is set on the agent, for all his tasks, still isn't taken", async () => {
    const shared = join(server.agentDir, "shared");
    mkdirSync(shared);
    const { first, next } = await stoppedAndRetried(shared);
    expect(first.cwd).toBe(shared);
    expect(next.cwd).not.toBe(shared);
  }, 480_000);
});
