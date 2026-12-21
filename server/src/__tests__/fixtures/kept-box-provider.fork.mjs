// Test-only sandbox provider that a real run can use from start to end, and whose boxes outlive the worker that made them.
//
// A box is one directory under the environment's own `stateDir`: box.json (its state and call counts) and root/ (its
// files). Every worker, of any server process on this host, reads the same directory, so a box that one worker acquired
// can be stopped, inspected and opened again by another. Stopping a box ends every process that runs in it and keeps
// its files; only a destroy removes them. A command on a stopped box is refused.
//
// It is not `stopped-box-copyback-provider.fork.mjs`: that one records calls for one seeded lease. This one runs the
// Runner, so it also makes each box its own directories, PATH and home, and copies files with their modes.
//
// Everything it needs comes from the environment's configuration (`stateDir`, `binDir`), because the server gives a
// plugin worker none of its own environment variables.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync, readFileSync, readdirSync, readlinkSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { chmod, copyFile, mkdir, rename, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { definePlugin, startWorkerRpcHost } from "@paperclipai/plugin-sdk";

export const KEPT_BOX_PROVIDER = "kept-box";
const ID_PREFIX = "kept-box://";
const MARKER = "KEPT_BOX_ID";

export const manifest = {
  id: "paperclip.kept-box-provider",
  apiVersion: 1,
  version: "1.0.0",
  displayName: "Kept Box Provider",
  description: "Test-only sandbox provider whose boxes are directories that outlive their worker.",
  author: "Paperclip",
  categories: ["automation"],
  capabilities: ["environment.drivers.register"],
  entrypoints: { worker: "./worker.mjs" },
  environmentDrivers: [{
    driverKey: KEPT_BOX_PROVIDER,
    kind: "sandbox_provider",
    displayName: "Kept Box",
    supportsReusableLeases: true,
    configSchema: { type: "object", required: ["stateDir"], properties: {
      image: { type: "string", default: "kept-box:test" },
      stateDir: { type: "string", description: "Directory that holds the boxes." },
      binDir: { type: "string", description: "Directory of the executables every box has installed." },
      timeoutMs: { type: "number", default: 120_000 },
      reuseLease: { type: "boolean", default: true },
    } },
  }],
};

/** Writes the small plugin package that `POST /api/plugins/install` takes by path. This file stays where it is. */
export async function writeKeptBoxProviderPackage(directory) {
  const self = JSON.stringify(import.meta.url);
  await mkdir(directory, { recursive: true });
  await writeFile(path.join(directory, "package.json"), JSON.stringify({ name: "@paperclipai/test-kept-box-provider",
    version: manifest.version, type: "module", private: true, paperclipPlugin: { manifest: "./manifest.mjs", worker: "./worker.mjs" } }));
  await writeFile(path.join(directory, "manifest.mjs"), `export { manifest as default } from ${self};\n`);
  await writeFile(path.join(directory, "worker.mjs"), `import { startKeptBoxWorker } from ${self};\nstartKeptBoxWorker();\n`);
  return directory;
}

/** What a test reads about the boxes of one state directory, in the order they were made. */
export function readKeptBoxes(stateDir) {
  let names = [];
  try { names = readdirSync(path.join(stateDir, "boxes")); } catch { return []; }
  return names.map(name => readBox(stateDir, ID_PREFIX + name)).filter(Boolean)
    .sort((left, right) => left.createdAt.localeCompare(right.createdAt));
}

function boxDirectory(stateDir, providerLeaseId) {
  if (typeof stateDir !== "string" || !path.isAbsolute(stateDir)) throw new Error("The kept-box environment needs an absolute stateDir");
  const name = typeof providerLeaseId === "string" && providerLeaseId.startsWith(ID_PREFIX) ? providerLeaseId.slice(ID_PREFIX.length) : "";
  if (!/^[0-9a-f-]{36}$/.test(name)) throw new Error("Not a kept box");
  return path.join(stateDir, "boxes", name);
}

function readBox(stateDir, providerLeaseId) {
  try { return JSON.parse(readFileSync(path.join(boxDirectory(stateDir, providerLeaseId), "box.json"), "utf8")); }
  catch (error) { if (error?.code === "ENOENT") return null; throw error; }
}

function writeBox(stateDir, box) {
  const directory = boxDirectory(stateDir, box.providerLeaseId);
  mkdirSync(directory, { recursive: true });
  const temporary = path.join(directory, `box.${randomUUID()}.tmp`);
  writeFileSync(temporary, JSON.stringify(box));
  renameSync(temporary, path.join(directory, "box.json"));
}

function record(stateDir, call, providerLeaseId, detail = {}) {
  appendFileSync(path.join(stateDir, "calls.jsonl"), `${JSON.stringify({ at: new Date().toISOString(), worker: process.pid, call, providerLeaseId, ...detail })}\n`);
}

const rootOf = (stateDir, providerLeaseId) => path.join(boxDirectory(stateDir, providerLeaseId), "root");

function leaseReply(stateDir, box, config) {
  const root = rootOf(stateDir, box.providerLeaseId);
  return { providerLeaseId: box.providerLeaseId, metadata: { provider: KEPT_BOX_PROVIDER, image: config.image ?? "kept-box:test",
    reuseLease: config.reuseLease !== false, remoteCwd: path.join(root, "workspace") } };
}

/** The processes that run in a box: they carry its marker, or were started from its files. */
export function keptBoxProcesses(stateDir, providerLeaseId) {
  const root = rootOf(stateDir, providerLeaseId);
  const found = [];
  for (const entry of readdirSync("/proc")) {
    if (!/^[0-9]+$/.test(entry) || Number(entry) === process.pid) continue;
    try {
      if (/^State:\s+[ZX]/m.test(readFileSync(`/proc/${entry}/status`, "utf8"))) continue;
      const command = readFileSync(`/proc/${entry}/cmdline`, "utf8").split("\0").filter(Boolean);
      const marked = readFileSync(`/proc/${entry}/environ`, "utf8").split("\0").includes(`${MARKER}=${providerLeaseId}`);
      let inside = false;
      for (const link of ["exe", "cwd"]) try { inside ||= readlinkSync(`/proc/${entry}/${link}`).startsWith(`${root}/`); } catch { /* not readable */ }
      if (marked || inside) found.push({ pid: Number(entry), command });
    } catch { /* it ended while it was read, or is another user's */ }
  }
  return found;
}

async function endProcesses(stateDir, providerLeaseId) {
  const deadline = Date.now() + 10_000;
  for (;;) {
    const running = keptBoxProcesses(stateDir, providerLeaseId);
    if (running.length === 0) return;
    if (Date.now() >= deadline) throw new Error("The box still has running processes");
    for (const { pid } of running) try { process.kill(pid, "SIGKILL"); } catch { /* already gone */ }
    await new Promise(resolve => setTimeout(resolve, 50));
  }
}

async function stopBox(params, call) {
  const { stateDir } = params.config;
  if (!params.providerLeaseId) throw new Error("A stop needs the exact box");
  const box = readBox(stateDir, params.providerLeaseId);
  record(stateDir, call, params.providerLeaseId, { found: Boolean(box) });
  if (!box) return { providerLeaseId: params.providerLeaseId, state: "destroyed" };
  // Refuse new commands first, then end the ones that run.
  writeBox(stateDir, { ...box, state: "stopped", stops: box.stops + 1 });
  await endProcesses(stateDir, params.providerLeaseId);
  return { providerLeaseId: params.providerLeaseId, state: "stopped" };
}

function runInBox(params, input) {
  const { stateDir, binDir, timeoutMs } = params.config;
  const providerLeaseId = params.lease?.providerLeaseId;
  const box = readBox(stateDir, providerLeaseId);
  if (box?.state !== "active") throw new Error(`The box is ${box ? box.state : "gone"}`);
  const root = rootOf(stateDir, providerLeaseId);
  const limit = input.timeoutMs ?? timeoutMs ?? 120_000;
  return new Promise((resolve, reject) => {
    const child = spawn(input.command, input.args ?? [], {
      cwd: input.cwd || path.join(root, "workspace"),
      env: { PATH: [path.join(root, "bin"), binDir, path.dirname(process.execPath), "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"].filter(Boolean).join(":"),
        HOME: path.join(root, "home"), TMPDIR: path.join(root, "tmp"), LANG: "C.UTF-8", ...(input.env ?? {}), [MARKER]: providerLeaseId },
      stdio: ["pipe", "pipe", "pipe"],
    });
    const output = { stdout: [], stderr: [] };
    let timedOut = false;
    const timer = limit > 0 ? setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, limit) : null;
    child.stdout.on("data", chunk => output.stdout.push(chunk));
    child.stderr.on("data", chunk => output.stderr.push(chunk));
    child.on("error", error => { if (timer) clearTimeout(timer); reject(error); });
    child.on("close", (exitCode, signal) => {
      if (timer) clearTimeout(timer);
      resolve({ exitCode: timedOut ? null : exitCode, signal, timedOut,
        stdout: Buffer.concat(output.stdout).toString("utf8"), stderr: Buffer.concat(output.stderr).toString("utf8") });
    });
    child.stdin.on("error", () => {});
    child.stdin.end(input.stdin ?? "");
  });
}

/** One tar stream from a directory to a directory: modes and links kept, the excluded names left out. */
function copyDirectory(mapping) {
  const names = (mapping.exclude ?? []).map(entry => entry.replace(/^(?:\.\/)+/, "").replace(/\/+$/, "")).filter(Boolean);
  const excludes = mapping.preserveSourceEntries ? ["--anchored", "--no-wildcards", ...names.map(name => `--exclude=./${name}`)]
    : names.map(name => `--exclude=${name}`);
  return new Promise((resolve, reject) => {
    const from = spawn("tar", ["-C", mapping.sourcePath, ...excludes, ...(mapping.followSymlinks ? ["-h"] : []), "-cf", "-", "."], { stdio: ["ignore", "pipe", "pipe"] });
    const to = spawn("tar", ["-C", mapping.targetPath, "-xpf", "-"], { stdio: ["pipe", "ignore", "pipe"] });
    const errors = [];
    for (const child of [from, to]) { child.stderr.on("data", chunk => errors.push(chunk)); child.on("error", reject); }
    from.stdout.pipe(to.stdin).on("error", () => {});
    const ended = child => new Promise(done => child.on("close", done));
    void Promise.all([ended(from), ended(to)]).then(codes => codes.every(code => code === 0) ? resolve()
      : reject(new Error(`The box copy failed: ${Buffer.concat(errors).toString("utf8").slice(0, 2_000)}`)));
  });
}

async function copyMapping(mapping) {
  if (mapping.kind === "directory") {
    await mkdir(mapping.targetPath, { recursive: true });
    await copyDirectory(mapping);
  } else {
    await mkdir(path.dirname(mapping.targetPath), { recursive: true });
    const temporary = `${mapping.targetPath}.${randomUUID()}.tmp`;
    await writeFile(temporary, "", { mode: 0o600 });
    await copyFile(mapping.sourcePath, temporary);
    await rename(temporary, mapping.targetPath);
  }
  if (mapping.mode !== undefined) await chmod(mapping.targetPath, mapping.mode);
}

async function sync(params, call) {
  const box = readBox(params.config.stateDir, params.lease?.providerLeaseId);
  if (box?.state !== "active") throw new Error(`The box is ${box ? box.state : "gone"}`);
  record(params.config.stateDir, call, params.lease.providerLeaseId, { operations: params.operations.length });
  for (const operation of params.operations) {
    for (const mapping of operation.files) await copyMapping(mapping);
    for (const after of operation.postUploadCommands ?? []) {
      const result = await runInBox(params, { command: "/bin/sh", args: ["-c", after.command], cwd: after.cwd, timeoutMs: after.timeoutMs });
      if (result.timedOut || result.exitCode !== 0) throw new Error(`The command after the copy failed: ${result.stderr.slice(0, 2_000)}`);
    }
  }
  return { operations: params.operations.map(operation => ({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: 0 })) };
}

export const plugin = definePlugin({
  async setup() {},
  async onHealth() { return { status: "ok" }; },
  async onEnvironmentValidateConfig(params) {
    if (typeof params.config.stateDir !== "string" || !path.isAbsolute(params.config.stateDir)) return { ok: false, errors: ["stateDir must be an absolute path"] };
    return { ok: true, normalizedConfig: params.config };
  },
  async onEnvironmentProbe() { return { ok: true, summary: "Kept boxes are ready." }; },
  async onEnvironmentAcquireLease(params) {
    const { stateDir } = params.config;
    const box = { providerLeaseId: ID_PREFIX + randomUUID(), state: "active", createdAt: new Date().toISOString(),
      companyId: params.companyId, issueId: params.issueId ?? null, runId: params.runId, resumes: 0, stops: 0 };
    const root = rootOf(stateDir, box.providerLeaseId);
    for (const name of ["workspace", "home", "tmp", "bin"]) mkdirSync(path.join(root, name), { recursive: true });
    writeBox(stateDir, box);
    record(stateDir, "acquire", box.providerLeaseId, { runId: params.runId, issueId: params.issueId ?? null });
    return leaseReply(stateDir, box, params.config);
  },
  async onEnvironmentResumeLease(params) {
    const { stateDir } = params.config;
    const box = readBox(stateDir, params.providerLeaseId);
    record(stateDir, "resume", params.providerLeaseId, { from: box?.state ?? "gone", lastRun: params.lastRun ?? null });
    if (!box) throw new Error("The box is gone");
    const opened = { ...box, state: "active", resumes: box.resumes + 1 };
    writeBox(stateDir, opened);
    return leaseReply(stateDir, opened, params.config);
  },
  async onEnvironmentInspectLease(params) {
    return { providerLeaseId: params.providerLeaseId, state: readBox(params.config.stateDir, params.providerLeaseId)?.state ?? "destroyed" };
  },
  async onEnvironmentStopLease(params) { return stopBox(params, "stop"); },
  // A release never loses the files: the box is stopped and can be opened again.
  async onEnvironmentReleaseLease(params) { return params.providerLeaseId ? stopBox(params, "release") : undefined; },
  async onEnvironmentDestroyLease(params) {
    if (!params.providerLeaseId) return undefined;
    await stopBox(params, "destroy");
    rmSync(boxDirectory(params.config.stateDir, params.providerLeaseId), { recursive: true, force: true });
    return { providerLeaseId: params.providerLeaseId, state: "destroyed" };
  },
  async onEnvironmentRealizeWorkspace(params) {
    const cwd = path.join(rootOf(params.config.stateDir, params.lease.providerLeaseId), "workspace");
    await mkdir(cwd, { recursive: true });
    return { cwd, metadata: { provider: KEPT_BOX_PROVIDER, remoteCwd: cwd } };
  },
  async onEnvironmentExecute(params) { return runInBox(params, params); },
  async onEnvironmentSyncIn(params) { return sync(params, "sync_in"); },
  async onEnvironmentSyncOut(params) { return sync(params, "sync_out"); },
});

export function startKeptBoxWorker() { startWorkerRpcHost({ plugin }); }

/** Removes every box of a state directory and ends what runs in them. */
export async function removeKeptBoxes(stateDir) {
  for (const box of readKeptBoxes(stateDir)) await endProcesses(stateDir, box.providerLeaseId);
  await rm(stateDir, { recursive: true, force: true });
}

// `node kept-box-provider.fork.mjs <directory>` writes the package, for a server that is driven from outside.
if (process.argv[1] && process.argv[2] && import.meta.url === pathToFileURL(process.argv[1]).href) await writeKeptBoxProviderPackage(process.argv[2]);
