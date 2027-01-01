import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { appendFile, cp, mkdir, readFile, readdir, stat } from "node:fs/promises";
import path from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A sandbox provider whose sandboxes are folders on this host. Each one has its own workspace, home and temp folder, and
// each command is a real child process with only the sandbox's own environment (`config.env`) and what the server passes.
// `config.root` holds the sandboxes. Beside them, out of their reach, `commands.jsonl` records each command, with
// only the names of what the server put in its environment, since a value can be a login.
const boxOf = (config, providerLeaseId) => path.join(config.root, "boxes", path.basename(providerLeaseId));
const leaseOf = (config, providerLeaseId) => ({ providerLeaseId,
  metadata: { provider: config.provider, remoteCwd: path.join(boxOf(config, providerLeaseId), "work") } });
const present = box => stat(box).then(() => true, () => false);

function run({ command, args = [], cwd, env, stdin, timeoutMs }) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { cwd, env, stdio: ["pipe", "pipe", "pipe"], timeout: timeoutMs });
    let stdout = "", stderr = "";
    child.stdout.on("data", chunk => { stdout += chunk; });
    child.stderr.on("data", chunk => { stderr += chunk; });
    child.stdin.on("error", () => {});
    child.stdin.end(stdin ?? "");
    child.on("error", reject);
    child.on("close", (code, signal) => resolve({ exitCode: code, signal, timedOut: child.killed, stdout, stderr }));
  });
}

async function transfer({ operations }, environment) {
  const results = [];
  for (const operation of operations) {
    for (const file of operation.files) {
      await mkdir(path.dirname(file.targetPath), { recursive: true });
      await cp(file.sourcePath, file.targetPath, { recursive: true, force: true, verbatimSymlinks: true });
    }
    for (const command of operation.postUploadCommands ?? []) await checked(command, environment);
    results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: 0 });
  }
  return { operations: results };
}
async function checked(command, environment) {
  const result = await run({ command: "/bin/sh", args: ["-c", command.command], cwd: command.cwd, env: environment, timeoutMs: command.timeoutMs });
  if (result.exitCode !== 0) throw new Error(`sandbox command failed: ${result.stderr}`);
}
/** The provider ends a sandbox: its programs and its files. Some of the server's own folders there are read-only. */
async function end(box) {
  for (const pid of (await readdir("/proc").catch(() => [])).filter(name => /^[0-9]+$/.test(name))) {
    const environment = await readFile(`/proc/${pid}/environ`, "utf8").catch(() => "");
    if (environment.split("\0").includes(`SANDBOX=${box}`)) try { process.kill(Number(pid), "SIGKILL"); } catch {}
  }
  if (await present(box)) await checked({ command: 'chmod -R u+rwX "$BOX" && rm -rf "$BOX"', cwd: "/" }, { PATH: process.env.PATH, BOX: box });
}
const environmentOf = (config, box) => ({ ...config.env, SANDBOX: box, HOME: path.join(box, "home"), TMPDIR: path.join(box, "tmp") });

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentValidateConfig({ config }) { return { ok: true, normalizedConfig: config }; },
  async onEnvironmentProbe() { return { ok: true, summary: "ready" }; },
  async onEnvironmentAcquireLease({ config }) {
    const providerLeaseId = randomUUID();
    for (const name of ["work", "home", "tmp"]) await mkdir(path.join(boxOf(config, providerLeaseId), name), { recursive: true });
    if (config.home) await cp(config.home, path.join(boxOf(config, providerLeaseId), "home"), { recursive: true });
    return leaseOf(config, providerLeaseId);
  },
  async onEnvironmentResumeLease({ config, providerLeaseId }) {
    if (!await present(boxOf(config, providerLeaseId))) throw new Error("sandbox not found");
    return leaseOf(config, providerLeaseId);
  },
  async onEnvironmentInspectLease({ config, providerLeaseId }) {
    return { providerLeaseId, state: await present(boxOf(config, providerLeaseId)) ? "active" : "destroyed" };
  },
  async onEnvironmentRealizeWorkspace({ lease }) { return { cwd: lease.metadata.remoteCwd }; },
  async onEnvironmentExecute({ config, lease, command, args, cwd, env, stdin, timeoutMs }) {
    const box = boxOf(config, lease.providerLeaseId);
    await appendFile(path.join(config.root, "commands.jsonl"), `${JSON.stringify({ box, command, args,
      env: Object.keys(env ?? {}).filter(name => env[name]) })}\n`);
    // A command that has the text in `reject` in an argument fails at the provider, whose error repeats its settings.
    const rejected = await readFile(path.join(config.root, "reject"), "utf8").catch(() => "");
    if (rejected && args.some(arg => arg.includes(rejected))) throw new Error(`provider error for ${JSON.stringify(config)}`);
    return await run({ command, args, cwd: cwd ?? box, env: { ...environmentOf(config, box), ...env }, stdin, timeoutMs });
  },
  async onEnvironmentSyncIn({ config, lease, ...input }) { return transfer(input, environmentOf(config, boxOf(config, lease.providerLeaseId))); },
  async onEnvironmentSyncOut({ config, lease, ...input }) { return transfer(input, environmentOf(config, boxOf(config, lease.providerLeaseId))); },
  // A released sandbox stays when the server may use it again, with its programs, as a provider that pauses one keeps it.
  async onEnvironmentReleaseLease({ config, providerLeaseId }) {
    if (!providerLeaseId) return;
    if (config.reuseLease) return { providerLeaseId, state: "stopped" };
    await end(boxOf(config, providerLeaseId));
    return { providerLeaseId, state: "destroyed" };
  },
  async onEnvironmentStopLease({ providerLeaseId }) { return { providerLeaseId, state: "stopped" }; },
  async onEnvironmentDestroyLease({ config, providerLeaseId }) {
    if (providerLeaseId) await end(boxOf(config, providerLeaseId));
    return { providerLeaseId, state: "destroyed" };
  },
}), import.meta.url);
