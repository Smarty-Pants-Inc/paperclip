import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";

// Two real servers on one database, as a deployment with a page server and a
// controller has them, and no address between them. A person's Stop lands on the
// page server; only the controller holds the direct program.
const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };

// Each server gets its own machine name, as two containers have.
const onMachine = (name: string) => ({ NODE_OPTIONS: `--import=data:text/javascript,${encodeURIComponent(
  `import os from "node:os"; import { syncBuiltinESMExports } from "node:module"; os.hostname = () => "${name}"; syncBuiltinESMExports();`)}` });

async function until<T>(what: string, read: () => Promise<T | null | undefined | false>, deadlineMs = 60_000): Promise<T> {
  const end = Date.now() + deadlineMs;
  for (;;) {
    const value = await read();
    if (value) return value;
    if (Date.now() > end) throw new Error(`Not seen by the deadline: ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

suite("a direct program stopped from a server that does not run it", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string;
  let pages: ServerProcess;
  let controller: ServerProcess;
  let cookie: string;
  let companyId: string;
  const programs: number[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-stop-elsewhere-");
    root = await mkdtemp(join(tmpdir(), "paperclip-stop-elsewhere-"));
    const url = new URL(database.connectionString);
    await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    // The servers share one secrets key, as they share the database.
    const shared = { PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(root, "master.key"), PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: url.host + url.pathname };
    await Promise.all([mkdir(join(root, "pages")), mkdir(join(root, "controller"))]);
    // One after the other: the first applies the migrations.
    controller = await startServerProcess(database.connectionString, join(root, "controller"), await freePort(), undefined,
      { ...shared, ...onMachine("test-controller"), PAPERCLIP_SERVER_ROLE: "controller" });
    pages = await startServerProcess(database.connectionString, join(root, "pages"), await freePort(), undefined,
      { ...shared, ...onMachine("test-pages"), PAPERCLIP_SERVER_ROLE: "api" });
    const person = await signUp(pages, "ada");
    cookie = person.cookie;
    expect((await pages.api(cookie, "POST", "/bootstrap/claim", {})).status).toBe(200);
    const company = await pages.api(cookie, "POST", "/companies", { name: "TEST Stop" });
    expect(company.status, JSON.stringify(company.body)).toBe(201);
    companyId = company.body.id;
  }, STARTUP_DEADLINE_MS * 2);

  afterAll(async () => {
    for (const pid of programs) if (alive(pid)) process.kill(-pid, "SIGKILL");
    await pages?.stop();
    await controller?.stop();
    await database?.cleanup();
    if (root) {
      // A server keeps its runtime assets read-only.
      execFileSync("chmod", ["-R", "u+w", root]);
      await rm(root, { recursive: true, force: true });
    }
  }, 60_000);

  /** An agent whose program works until it is ended, and the run it is working in. */
  async function working(name: string, before = "") {
    const pidFile = join(root, `${name}.pid`);
    const agent = await pages.api(cookie, "POST", `/companies/${companyId}/agents`, {
      name, role: "engineer", adapterType: "process",
      adapterConfig: { command: "/bin/sh", args: ["-c", `${before}echo $$ > '${pidFile}'; while :; do sleep 1; done`], graceSec: 2 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    expect(agent.status, JSON.stringify(agent.body)).toBe(201);
    const task = await pages.api(cookie, "POST", `/companies/${companyId}/issues`,
      { title: `Watch the made-up queue (${name})`, status: "todo", assigneeAgentId: agent.body.id });
    expect(task.status, JSON.stringify(task.body)).toBe(201);
    const pid = await until("the program started", async () =>
      existsSync(pidFile) && Number((await readFile(pidFile, "utf8")).trim()), 90_000);
    programs.push(pid);
    const run = await until("the run is running", async () => {
      const runs = await pages.api(cookie, "GET", `/companies/${companyId}/heartbeat-runs?agentId=${agent.body.id}`);
      return (runs.body as unknown as Array<{ id: string; status: string }>).find((entry) => entry.status === "running");
    });
    return { agentId: agent.body.id as string, runId: run.id, pid };
  }

  async function endsAndIsConfirmed(work: { runId: string; pid: number }) {
    await until("the program ended", async () => !alive(work.pid), 45_000);
    const run = await until("the Stop is confirmed", async () => {
      const read = await pages.api(cookie, "GET", `/heartbeat-runs/${work.runId}`);
      return read.body.resultJson?.executionCancellation?.state === "acknowledged" && read.body;
    }, 30_000);
    expect(run.status).toBe("cancelled");
  }

  it("ends after a Stop, and the Stop is confirmed", async () => {
    const work = await working("stop");
    expect((await pages.api(cookie, "POST", `/heartbeat-runs/${work.runId}/cancel`, {})).status).toBe(200);
    await endsAndIsConfirmed(work);
  }, 180_000);

  it("ends after a Stop also when the program ignores the polite signal", async () => {
    const work = await working("stubborn", "trap '' TERM INT; ");
    expect((await pages.api(cookie, "POST", `/heartbeat-runs/${work.runId}/cancel`, {})).status).toBe(200);
    await endsAndIsConfirmed(work);
  }, 180_000);

  it("ends after the agent is paused", async () => {
    const work = await working("pause");
    // 202: at that moment the page server can't say that the program has ended.
    expect((await pages.api(cookie, "POST", `/agents/${work.agentId}/pause`, {})).status).toBe(202);
    await endsAndIsConfirmed(work);
  }, 180_000);
});
