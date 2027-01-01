// Fork: the fake sandbox provider clears up after itself when its server stops, starts again and destroys a sandbox.
// Black box: the real plugin worker process, spoken to over its own line protocol, and real folders.
import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { chmod, mkdir, mkdtemp, readdir, realpath, rm, stat, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { afterEach, beforeEach, expect, it } from "vitest";

const repo = path.resolve(import.meta.dirname, "../../..");
const RUNTIME = "workspace/.paperclip-runtime/paperclip-runner";
const SESSION = `${RUNTIME}/sessions/one/context/session.jsonl`;
const RESTAGED = [`${RUNTIME}/provider-pack`, `${RUNTIME}/bin/paperclip-runnerd`, `${RUNTIME}/disk-reserve`];
const ONLY_COPY = [SESSION, `${RUNTIME}/diagnostics/runner.log`, "workspace/work.txt"];
const base = { driverKey: "fake-plugin", companyId: "company", environmentId: "environment", config: { reuseLease: true } };
const RECORDS = [`${RUNTIME}/diagnostics/runner.log`, SESSION];
type Lease = { providerLeaseId: string; metadata: Record<string, unknown> & { fakeRootDir: string } };

let temporary: string;
let children: ChildProcess[];
beforeEach(async () => {
  temporary = await realpath(await mkdtemp(path.join(tmpdir(), "fake-sandbox-test-")));
  children = [];
});
afterEach(async () => {
  for (const child of children) if (child.exitCode === null && child.signalCode === null) { child.kill("SIGKILL"); await once(child, "close"); }
  for (const name of await readdir(temporary)) await chmod(path.join(temporary, name, path.dirname(SESSION)), 0o700).catch(() => undefined);
  await rm(temporary, { recursive: true, force: true });
});

const named = (lease: Lease) => ({ providerLeaseId: lease.providerLeaseId, leaseMetadata: lease.metadata });
async function startWorker() {
  const child = spawn(process.execPath, ["--import", path.join(repo, "server/node_modules/tsx/dist/loader.mjs"),
    path.join(repo, "packages/plugins/paperclip-plugin-fake-sandbox/src/worker.ts")],
  { env: { PATH: process.env.PATH, TMPDIR: temporary }, stdio: ["pipe", "pipe", "inherit"] });
  children.push(child);
  const waiting = new Map<number, { resolve(value: unknown): void; reject(error: Error): void }>();
  createInterface({ input: child.stdout! }).on("line", (line) => {
    const message = JSON.parse(line);
    const call = waiting.get(message.id);
    if (!call || message.method) return;
    waiting.delete(message.id);
    if (message.error) call.reject(new Error(message.error.message)); else call.resolve(message.result);
  });
  child.once("close", () => { for (const call of waiting.values()) call.reject(new Error("The worker ended.")); });
  let id = 0;
  const call = <T>(method: string, params: unknown) => new Promise<T>((resolve, reject) => {
    waiting.set(++id, { resolve: resolve as (value: unknown) => void, reject });
    child.stdin!.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
  });
  await call("initialize", { manifest: { id: "fake" }, config: {}, instanceInfo: { instanceId: "test", hostVersion: "0" }, apiVersion: 1 });
  return {
    acquire: (scope = {}) => call<Lease>("environmentAcquireLease", { ...base, ...scope, runId: "run" }),
    resume: (lease: Lease, scope = {}) => call<Lease>("environmentResumeLease", { ...base, ...scope, ...named(lease) }),
    release: (lease: Lease, scope = {}) => call("environmentReleaseLease", { ...base, ...scope, ...named(lease) }),
    destroy: (lease: Lease, scope = {}) => call("environmentDestroyLease", { ...base, ...scope, ...named(lease) }),
    inspect: async (lease: Lease, scope = {}) =>
      (await call<{ state: string }>("environmentInspectLease", { ...base, ...scope, ...named(lease) })).state,
    realize: (lease: Lease, scope = {}) => call("environmentRealizeWorkspace", { ...base, ...scope, lease, workspace: {} }),
    /** A stopping server signals its process group, then its end closes the worker's input. */
    async serverStops() {
      const closed = once(child, "close");
      child.kill("SIGTERM");
      child.stdin!.end();
      await closed;
    },
  };
}

/** What a turn leaves in a sandbox, including a directory that Paperclip makes read-only. */
async function stage(root: string) {
  for (const file of [`${RUNTIME}/provider-pack/pi/index.js`, ...RESTAGED.slice(1), ...ONLY_COPY]) {
    await mkdir(path.join(root, path.dirname(file)), { recursive: true });
    await writeFile(path.join(root, file), file);
  }
  await chmod(path.join(root, path.dirname(SESSION)), 0o500);
}
/** Every file in a sandbox, without the plugin's own note. */
async function files(root: string) {
  const entries = await readdir(root, { recursive: true, withFileTypes: true });
  return entries.filter((entry) => !entry.isDirectory()).map((entry) => path.relative(root, path.join(entry.parentPath, entry.name)))
    .filter((name) => name !== "lease.json").sort();
}
const sandboxes = async () => (await readdir(temporary)).filter((name) => name.startsWith("paperclip-fake-sandbox-"));
async function present(root: string, files: string[]) {
  const found = await Promise.all(files.map((file) => stat(path.join(root, file)).then(() => file, () => null)));
  return found.filter((file) => file !== null);
}

it("drops what can be staged again when the server stops, and nothing else", async () => {
  const worker = await startWorker();
  const root = (await worker.acquire()).metadata.fakeRootDir;
  await stage(root);
  await worker.serverStops();
  expect(await present(root, RESTAGED)).toEqual([]);
  expect(await present(root, ONLY_COPY)).toEqual(ONLY_COPY);
}, 60_000);

it("resumes the same folder after a restart, and destroys it after another", async () => {
  const first = await startWorker();
  const lease = await first.acquire();
  const root = lease.metadata.fakeRootDir;
  await stage(root);
  await first.serverStops();

  const second = await startWorker();
  const resumed = await second.resume(lease);
  expect(await sandboxes()).toEqual([path.basename(root)]);
  expect(resumed.metadata.fakeRootDir).toBe(root);
  await second.serverStops();
  expect(await present(root, ONLY_COPY)).toEqual(ONLY_COPY);

  const third = await startWorker();
  await third.destroy(lease);
  expect(await files(root)).toEqual(RECORDS);
}, 60_000);

it.each([
  ["destroy", "in one process", false], ["destroy", "after a restart", true],
  ["release", "in one process", false], ["release", "after a restart", true],
] as const)("keeps session files and logs at a %s %s, and nothing else", async (step, _when, restart) => {
  const scope = { config: { reuseLease: step === "destroy" } };
  let worker = await startWorker();
  const [lease, empty] = [await worker.acquire(scope), await worker.acquire({ ...scope, environmentId: "another" })];
  await stage(lease.metadata.fakeRootDir);
  if (restart) { await worker.serverStops(); worker = await startWorker(); }
  await worker[step](lease, scope);
  await worker[step](empty, { ...scope, environmentId: "another" });
  expect(await sandboxes()).toEqual([path.basename(lease.metadata.fakeRootDir)]);
  expect(await files(lease.metadata.fakeRootDir)).toEqual(RECORDS);
}, 60_000);

it("keeps a destroyed sandbox destroyed, also after a restart", async () => {
  const first = await startWorker();
  const lease = await first.acquire();
  const root = lease.metadata.fakeRootDir;
  await stage(root);
  expect(await first.inspect(lease)).toBe("active");
  await first.destroy(lease);
  expect(await first.inspect(lease)).toBe("destroyed");
  await first.serverStops();

  const second = await startWorker();
  expect(await second.inspect(lease)).toBe("destroyed");
  expect((await second.resume(lease)).metadata.fakeRootDir).not.toBe(root);
  await second.destroy(lease);
  expect(await files(root)).toEqual(RECORDS);
}, 60_000);

it("gives no company the sandbox of another, in one process or after a restart", async () => {
  const other = { companyId: "other" };
  let worker = await startWorker();
  const lease = await worker.acquire();
  const root = lease.metadata.fakeRootDir;
  await stage(root);
  expect((await worker.acquire()).metadata.fakeRootDir).toBe(root);
  expect((await worker.acquire(other)).metadata.fakeRootDir).not.toBe(root);
  for (const restart of [false, true]) {
    if (restart) { await worker.serverStops(); worker = await startWorker(); }
    for (const step of ["inspect", "resume", "realize", "release", "destroy"] as const) {
      await expect(worker[step](lease, { ...other, config: {} }), step).rejects.toThrow("belongs to another lease");
    }
    expect(await worker.inspect(lease)).toBe("active");
    expect((await worker.acquire(other)).metadata.fakeRootDir).not.toBe(root);
  }
  expect(await present(root, ONLY_COPY)).toEqual(ONLY_COPY);
}, 60_000);

it("changes nothing when it only inspects a sandbox", async () => {
  const first = await startWorker();
  const lease = await first.acquire();
  await first.serverStops();
  await stage(lease.metadata.fakeRootDir);
  const second = await startWorker();
  expect(await second.inspect(lease)).toBe("active");
  await second.serverStops();
  expect(await present(lease.metadata.fakeRootDir, RESTAGED)).toEqual(RESTAGED);
}, 60_000);

it("keeps a sandbox whole while its Runner still runs, and leaves another server's sandbox alone", async () => {
  const [server, other] = [await startWorker(), await startWorker()];
  const [running, foreign] = [(await server.acquire()).metadata.fakeRootDir, (await other.acquire()).metadata.fakeRootDir];
  await stage(running);
  await stage(foreign);
  const program = path.join(running, RESTAGED[1]!);
  await rm(program);
  await symlink(process.execPath, program);
  const runner = spawn(program, ["-e", "process.stdin.resume(); console.log('up')"], { stdio: ["pipe", "pipe", "inherit"] });
  children.push(runner);
  await once(runner.stdout!, "data");
  await server.serverStops();
  expect(await present(running, RESTAGED)).toEqual(RESTAGED);
  expect(await present(foreign, RESTAGED)).toEqual(RESTAGED);
}, 60_000);

it("removes nothing outside its own folders", async () => {
  const outside = path.join(temporary, "someone-else");
  const nested = path.join(outside, "paperclip-fake-sandbox-nested");
  await mkdir(path.join(outside, "disk-reserve"), { recursive: true });
  await mkdir(nested);
  const link = path.join(temporary, "paperclip-fake-sandbox-link");
  await symlink(outside, link);
  const worker = await startWorker();
  for (const fakeRootDir of [outside, nested, link, `${temporary}/paperclip-fake-sandbox-x/../someone-else`]) {
    await worker.destroy({ providerLeaseId: `fake-plugin://${fakeRootDir}`, metadata: { fakeRootDir } });
  }
  // A command in the sandbox swaps the Runner's directory for a link to someone else's.
  const root = (await worker.acquire()).metadata.fakeRootDir;
  await mkdir(path.join(root, path.dirname(RUNTIME)), { recursive: true });
  await symlink(outside, path.join(root, RUNTIME));
  await worker.serverStops();
  expect((await readdir(outside)).sort()).toEqual(["disk-reserve", "paperclip-fake-sandbox-nested"]);
}, 60_000);
