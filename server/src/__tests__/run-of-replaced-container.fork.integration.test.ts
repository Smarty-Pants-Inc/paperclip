import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { existsSync } from "node:fs";
import { chmod, copyFile, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir, userInfo } from "node:os";
import { basename, join, resolve } from "node:path";
import { randomBytes } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, createDb, heartbeatRuns, instanceUserRoles, issueComments } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, type ServerProcess } from "./helpers/private-work-switch.js";

// The real server, started as in its container: a process space of its own, the image's init as process 1 and the image's
// entrypoint. An agent on claude_local is in the middle of a turn when the server is killed. Its container ends with it, and
// another container takes the number of the free process space. The next server can't look the agent's process up. It has to
// end the turn and answer by itself, without a Stop. A made-up claude stands in for the provider; nothing else is replaced.

const entrypoint = resolve(import.meta.dirname, "../../../scripts/docker-entrypoint.sh");
const init = ["/usr/bin/tini", "/usr/bin/docker-init", "/usr/libexec/docker/docker-init", "/usr/local/bin/docker-init"].find(existsSync);
const initName = basename(init ?? "");
const inOwnSpace = ["-n", "unshare", "--pid", "--fork", "--kill-child", "--mount-proc"];

// The first turn of a task works until it is ended. Each later one answers in the task.
const claude = `#!${process.execPath}
const fs = require("node:fs"), { PAPERCLIP_TASK_ID: task, PAPERCLIP_RUN_ID: run, PAPERCLIP_API_URL: url, PAPERCLIP_API_KEY: key } = process.env;
if (process.argv.includes("--version")) { console.log("2.1.999 (Claude Code)"); process.exit(0); }
const say = (line) => console.log(JSON.stringify({ session_id: run, ...line })), first = __dirname + "/first-" + task;
process.stdin.resume().on("end", async () => {
  say({ type: "system", subtype: "init", model: "claude-sonnet-5-5" });
  if (!fs.existsSync(first)) { fs.writeFileSync(first, ""); setInterval(() => say({ type: "assistant", message: { content: [{ type: "text", text: "At work" }] } }), 1000); return; }
  await fetch(url + "/api/issues/" + task + "/comments", { method: "POST", body: JSON.stringify({ body: "Yes, I am back." }),
    headers: { authorization: "Bearer " + key, "x-paperclip-run-id": run, "content-type": "application/json" } });
  say({ type: "result", subtype: "success", is_error: false, result: "Yes, I am back.", usage: { input_tokens: 1, output_tokens: 1 } });
});
`;

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
let server: ServerProcess | undefined;
const neighbours: ChildProcess[] = [];

const childrenOf = (pid: number) => execFileSync("ps", ["-eo", "pid=,ppid=,comm="], { encoding: "utf8" }).split("\n")
  .map((line) => line.trim().split(/\s+/)).filter((row) => Number(row[1]) === pid).map((row) => ({ pid: Number(row[0]), name: row[2]! }));
/** Process 1 of the space that sudo and unshare opened. */
async function firstOf(opened: ChildProcess, name: string) {
  return until(`process 1 (${name})`, async () => {
    for (let pids = [opened.pid!]; pids.length;) {
      const below = pids.flatMap(childrenOf);
      const found = below.find((row) => row.name === name);
      if (found) return found.pid;
      pids = below.map((row) => row.pid);
    }
  }, 30_000);
}
const spaceOf = (pid: number) => execFileSync("sudo", ["-n", "readlink", `/proc/${pid}/ns/pid`], { encoding: "utf8" }).trim();

async function until<T>(what: string, look: () => Promise<T | undefined | null | false>, within: number): Promise<T> {
  for (const end = Date.now() + within; ;) {
    const found = await look();
    if (found) return found;
    if (Date.now() > end) throw new Error(`Not seen in time: ${what}`);
    await new Promise((done) => setTimeout(done, 250));
  }
}

beforeAll(async () => {
  expect(init, "the image's init, as Docker brings it along").toBeTruthy();
  database = await startEmbeddedPostgresTestDatabase("replaced-container-");
  db = createDb(database.connectionString);
  home = await mkdtemp(join(tmpdir(), "replaced-container-"));
  await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
  await writeFile(join(home, "claude"), claude, { mode: 0o755 });
  await copyFile(entrypoint, join(home, "docker-entrypoint.sh"));
  await chmod(join(home, "docker-entrypoint.sh"), 0o755);
}, 120_000);

/** sudo passes no signal on from here, so the space's process 1 is ended itself, and everything in it with that. */
const end = async (opened: ChildProcess, name: string) => execFileSync("sudo", ["-n", "kill", "-KILL", String(await firstOf(opened, name))]);

afterAll(async () => {
  for (const neighbour of neighbours) await end(neighbour, "sleep");
  if (server) {
    await end(server.child, initName);
    await server.exit;
  }
  await database?.cleanup();
  if (!home) return;
  execFileSync("chmod", ["-R", "u+rwX", home]);
  await rm(home, { recursive: true, force: true });
}, 120_000);

it("a turn that was at work when its server's container ended is ended by the next server, and the person is answered without a Stop", async () => {
  const port = await freePort(), { uid, gid } = userInfo();
  const start = () => startServerProcess(database.connectionString, home, port, undefined, { PAPERCLIP_CONTROLLER_LEASE_TTL_MS: "30000" }, (command, env) =>
    ["sudo", ...inOwnSpace, "setpriv", "--reuid", String(uid), "--regid", String(gid), "--init-groups",
      "env", "-i", ...Object.entries(env).flatMap(([name, value]) => value === undefined ? [] : [`${name}=${value}`]),
      init!, "-s", "--", join(home, "docker-entrypoint.sh"), ...command]);
  server = await start();
  const ada = await signUp(server, "ada");
  await db.insert(instanceUserRoles).values({ userId: ada.id, role: "instance_admin" });
  const api = async (method: string, path: string, body?: unknown) => {
    const reply = await server!.api(ada.cookie, method, path, body);
    expect(reply.status, `${method} ${path}: ${JSON.stringify(reply.body)}`).toBeLessThan(300);
    return reply.body;
  };
  const company = await api("POST", "/companies", { name: "Made-up company" });

  /** An agent on claude_local with a task, in the middle of its first turn. */
  const atWork = async (name: string) => {
    const agent = await api("POST", `/companies/${company.id}/agents`, { name, role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    await until(`${name} ready`, async () => (await db.select().from(agents).where(eq(agents.id, agent.id)))[0]?.lifecycleState === "ready", 60_000);
    await db.update(agents).set({ adapterType: "claude_local", adapterConfig: { engine: "cli", command: join(home, "claude"), model: "claude-sonnet-5-5" } })
      .where(eq(agents.id, agent.id));
    const task = await api("POST", `/companies/${company.id}/issues`, { title: `Order flour, ${name}`, status: "todo", assigneeAgentId: agent.id });
    const run = await until(`${name} at work`, async () => existsSync(join(home, `first-${task.id}`))
      && (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent.id))).find((row) => row.status === "running" && row.processPid), 60_000);
    return { taskId: task.id as string, runId: run.id, record: run.controllerProcess };
  };
  const runNow = async (id: string) => (await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0];
  const older = await atWork("Older"), unmarked = await atWork("Unmarked");
  expect(older.record, "the server's end takes its container along").toMatchObject({ endsProcessSpace: true });
  // A run from before this record existed, or of a server that isn't its container's main process.
  await db.update(heartbeatRuns).set({ controllerProcess: sql`${heartbeatRuns.controllerProcess} - 'endsProcessSpace'` }).where(eq(heartbeatRuns.id, unmarked.runId));

  const first = await firstOf(server.child, initName), space = spaceOf(first);
  execFileSync("sudo", ["-n", "kill", "-KILL", String(childrenOf(first)[0]!.pid)]);
  await server.exit;
  // Other containers start until one of them has the number that has become free.
  await until("a neighbour in the free process space", async () => {
    const neighbour = spawn("sudo", [...inOwnSpace, "sleep", "600"], { stdio: "ignore" });
    neighbours.push(neighbour);
    return spaceOf(await firstOf(neighbour, "sleep")) === space;
  }, 60_000);
  server = await start();

  await api("POST", `/issues/${older.taskId}/comments`, { body: "Are you still there?" });
  await until("the agent's answer", async () => (await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, older.taskId)))
    .some((comment) => comment.body === "Yes, I am back."), 180_000);
  expect(await runNow(older.runId)).toEqual({ status: "failed", errorCode: "process_lost" });

  expect((await runNow(unmarked.runId))?.status, "nothing proves that this agent's process is gone").toBe("running");
  await api("POST", `/heartbeat-runs/${unmarked.runId}/cancel`, {});
  expect((await runNow(unmarked.runId))?.status, "Stop still frees it").toBe("cancelled");
}, 420_000);
