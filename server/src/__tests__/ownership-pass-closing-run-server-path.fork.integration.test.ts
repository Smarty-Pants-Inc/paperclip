import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";

// Fork. The real server as its own process, with its own disposable database, driven through its HTTP routes.
// A task's run succeeds without a comment, so the server owes the task one follow-up run. While the server is still
// closing that run, the ownership pass judges the task's lock. It must leave the lock: the follow-up needs it.
// Nothing is timed. The agent's process works until the test has locked `issue_documents`, which closing a run reads
// (the task's summary) between the run's "succeeded" and its follow-up. The test lets go once the server's log says
// that the pass has judged the lock.

const repoRoot = path.resolve(import.meta.dirname, "../../..");

async function freePort(): Promise<number> {
  return await new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const address = probe.address();
      probe.close(() => resolve(typeof address === "object" && address ? address.port : 0));
    });
  });
}

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 200));
  }
}

async function startServer() {
  const work = mkdtempSync(path.join(os.tmpdir(), "paperclip-ownership-closing-run-"));
  const home = path.join(work, "home"), tmp = path.join(work, "tmp"), instanceId = "ownership-closing-run";
  mkdirSync(tmp, { recursive: true });
  const config = path.join(home, "instances", instanceId, "config.json");
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const serverLog = path.join(work, "server.log");
  // Written by a test: the next starts of a task get no place to work (environment-lease-fault-injection.ts).
  const refuseStarts = path.join(work, "refuse-starts.json");
  const child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"], {
    cwd: repoRoot, detached: true, stdio: ["ignore", openSync(serverLog, "a"), openSync(serverLog, "a")],
    env: { ...process.env, NODE_ENV: "test", TMPDIR: tmp, PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
      PAPERCLIP_INSTANCE_ID: instanceId, PAPERCLIP_CONFIG: config, PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base,
      PAPERCLIP_BIND: "loopback", PAPERCLIP_TELEMETRY_DISABLED: "1",
      PAPERCLIP_CHAOS_LEASE_FAULT_CONTROL: refuseStarts, PAPERCLIP_DEBUG_WORK_SIGNALS: "stale-issue-locks" },
  });
  const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
  let db: ReturnType<typeof createDb> | undefined;
  const stop = async () => {
    await db?.$client.end({ timeout: 0 }).catch(() => undefined);
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      try { process.kill(-child.pid, "SIGTERM"); } catch { /* already gone */ }
      const kill = setTimeout(() => { try { process.kill(-child.pid!, "SIGKILL"); } catch { /* already gone */ } }, 30_000);
      await exited;
      clearTimeout(kill);
    }
    try { execFileSync("chmod", ["-R", "u+rwX", work], { stdio: "ignore" }); } catch { /* removed below as far as it can be */ }
    rmSync(work, { recursive: true, force: true });
  };
  const log = () => readFileSync(serverLog, "utf8");
  try {
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    db = createDb((JSON.parse(readFileSync(config, "utf8")) as { database: { connectionString: string } }).database.connectionString);
  } catch (error) {
    const tail = (() => { try { return log().slice(-3_000); } catch { return ""; } })();
    await stop();
    throw new Error(`the server did not start: ${String(error)}\n${tail}`);
  }
  const req = async <T = any>(method: string, url: string, body?: unknown): Promise<T> => {
    const res = await fetch(`${base}${url}`, { method, headers: { "content-type": "application/json", origin: base },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    if (!res.ok) throw new Error(`${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  };
  return { db, req, log, stop, refuseStarts, finishWork: path.join(work, "finish-work"),
    taskFolders: path.join(home, "instances", instanceId, "isolated-workspaces") };
}

describe("a run the server is still closing, on a real server process", () => {
  let server: Awaited<ReturnType<typeof startServer>>;
  beforeAll(async () => { server = await startServer(); }, 330_000);
  afterAll(async () => { await server?.stop(); }, 60_000);

  it("keeps its task's lock through an ownership pass, so the task gets its follow-up run", async () => {
    const { db, req, log, finishWork } = server;
    const company = await req("POST", "/api/companies", { name: "Made-up company" });
    const agent = await req("POST", `/api/companies/${company.id}/agents`, { name: "Quiet worker", role: "engineer",
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e",
        `const t = setInterval(() => { if (require("node:fs").existsSync(${JSON.stringify(finishWork)})) clearInterval(t); }, 50)`] } });
    const issue = await req("POST", `/api/companies/${company.id}/issues`, { title: "A task whose run says nothing", status: "todo",
      assigneeAgentId: agent.id });
    const runs = () => req<any[]>("GET", `/api/companies/${company.id}/heartbeat-runs?agentId=${agent.id}`);
    const run = await until("the agent's process", async () =>
      (await runs()).find(row => row.status === "running" && row.processPid)) as { id: string };

    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; });
    const hold = db.transaction(async tx => {
      await tx.execute(sql`lock table issue_documents in access exclusive mode`);
      held();
      await released;
    });
    try {
      await Promise.race([holding, hold]);
      const judgedFrom = log().length;
      writeFileSync(finishWork, "");
      await until("the task's run to succeed", async () => (await runs()).some(row => row.id === run.id && row.status === "succeeded"));
      // The pass logs its verdicts when they change: this lock's owner goes from alive to gone.
      await until("the ownership pass to judge the lock", async () =>
        /issue_execution_lock[^}]*"?gone"?: ?[1-9]/.test(log().slice(judgedFrom)));
    } finally {
      release();
      await hold;
    }

    const closed = await until("the server to decide the follow-up", async () => {
      const row = await req("GET", `/api/heartbeat-runs/${run.id}`);
      return ["retry_queued", "retry_exhausted"].includes(row.issueCommentStatus) && row;
    });
    const actions = (await req<any[]>("GET", `/api/issues/${issue.id}/activity`)).map(row => row.action);
    expect.soft(actions).not.toContain("issue.stale_lock_cleared");
    expect(closed.issueCommentStatus).toBe("retry_queued");
    const followUp = await until("the follow-up run", async () => (await runs()).find(row => row.retryOfRunId === run.id));
    expect(followUp.contextSnapshot).toMatchObject({ issueId: issue.id, wakeReason: "missing_issue_comment" });
  }, 420_000);

  // A person presses Retry on a task whose start broke. That start finds no place to work, so the server owes the task
  // the next one. Closing the failed start reads `issue_work_products` before it plans that next start. The test holds it
  // there until the stale-lock sweep, which the run's own end wakes, has judged the task.
  it("keeps a person's Retry going when the lock sweep comes before the next start is planned", async () => {
    const { db, req, log, refuseStarts, taskFolders } = server;
    const company = await req("POST", "/api/companies", { name: "Made-up company, Retry" });
    const agent = await req("POST", `/api/companies/${company.id}/agents`, { name: "Runner worker", role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", agent: "pi" } });
    await until("the agent to be ready", async () => (await req("GET", `/api/agents/${agent.id}`)).status === "idle");
    // Its first start breaks before any work: the folder that holds the tasks' files is not a folder.
    mkdirSync(taskFolders, { recursive: true });
    renameSync(taskFolders, `${taskFolders}.aside`);
    writeFileSync(taskFolders, "");
    const issue = await req("POST", `/api/companies/${company.id}/issues`, { title: "A task whose start breaks", status: "todo",
      assigneeAgentId: agent.id });
    const runs = () => req<any[]>("GET", `/api/companies/${company.id}/heartbeat-runs?agentId=${agent.id}`);
    // The held table also holds the task's own page, so its state is read from the task's activity.
    const gaveUp = async () => (await req<any[]>("GET", `/api/issues/${issue.id}/activity`)).some(row =>
      row.details?.status === "blocked" && row.details.latestRunErrorCode === "environment_provider_unavailable");
    const offered = await until("the blocked task to offer Retry", async () => {
      const row = await req("GET", `/api/issues/${issue.id}`);
      return row.status === "blocked" && row.interruption?.canRetry && row.interruption;
    });
    rmSync(taskFolders);
    renameSync(`${taskFolders}.aside`, taskFolders);
    writeFileSync(refuseStarts, JSON.stringify({ token: "one-start", kind: "timeout", failures: 1 }));

    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; });
    const hold = db.transaction(async tx => {
      await tx.execute(sql`lock table issue_work_products in access exclusive mode`);
      held();
      await released;
    });
    let failed: any;
    try {
      await Promise.race([holding, hold]);
      await req("POST", `/api/issues/${issue.id}/retry`, { observedRunId: offered.observedRunId, idempotencyKey: randomUUID() });
      failed = await until("the start after Retry to fail", async () =>
        (await runs()).find(row => row.id !== offered.observedRunId && row.status === "failed"));
      const judgedFrom = log().length;
      expect(failed.errorCode).toBe("environment_provider_unavailable");
      // The sweep gives the task up, or books its next look and comes back at that time.
      await until("the lock sweep to judge the task", async () => await gaveUp() || log().slice(judgedFrom).split("\n").some(line =>
        line.includes('"stale-issue-locks"') && line.includes(issue.id) && line.includes('"deadline"')));
      expect.soft(await gaveUp()).toBe(false);
      // Only a Retry that goes on in the task's own folder is started again. This task has none yet, so the server chose a
      // new one. The test writes the other choice: the one the server makes when it can keep the task's folder.
      const kept = await db.execute(sql`update agent_wakeup_requests set payload = jsonb_set(payload, '{taskRetry,strategy}', '"continue"')
        where run_id = ${failed.id} and payload->'taskRetry'->>'strategy' = 'fresh_isolated_workspace' returning id`);
      expect(kept).toHaveLength(1);
    } finally {
      release();
      await hold;
    }

    const planning = await until("the server to decide the next start", async () => (await req<any[]>("GET",
      `/api/heartbeat-runs/${failed.id}/events`)).find(row => /bounded retry|could not revalidate/i.test(row.message ?? "")));
    expect.soft(planning.message).toContain("Scheduled bounded retry");
    expect.soft((await req("GET", `/api/issues/${issue.id}`)).status).toBe("in_progress");
    expect((await runs()).find(row => row.retryOfRunId === failed.id)).toMatchObject({ status: "scheduled_retry" });
  }, 420_000);
});
