import { execFileSync } from "node:child_process";
import { mkdir, symlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const sdk = fileURLToPath(new URL("../../../../packages/plugins/sdk", import.meta.url));

/**
 * Writes a sandbox provider plugin that a test server installs through its own route. A sandbox is a directory of this
 * machine, and its commands are real processes. The server reaches a sandbox's Runner as it reaches a hosted one: over a
 * wss endpoint that the plugin gives it, which leads to the port of this machine that the Runner really has. Returns the endpoint's certificate, for the server's NODE_EXTRA_CA_CERTS.
 */
export async function writeLoopbackSandboxPlugin(directory: string, boxes: string, runnerPort: number): Promise<string> {
  const key = join(directory, "ingress.key"), certificate = join(directory, "ingress.crt");
  await mkdir(join(directory, "node_modules", "@paperclipai"), { recursive: true });
  await mkdir(boxes, { recursive: true });
  await symlink(sdk, join(directory, "node_modules", "@paperclipai", "plugin-sdk"));
  execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", certificate, "-days", "1",
    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost"], { stdio: "ignore" });
  await writeFile(join(directory, "package.json"), JSON.stringify({ name: "paperclip-plugin-loopback-sandbox", version: "1.0.0", type: "module",
    private: true, paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" } }));
  await writeFile(join(directory, "manifest.js"), `export default ${JSON.stringify({ id: "paperclip.loopback-sandbox", apiVersion: 1, version: "1.0.0",
    displayName: "Loopback sandbox", description: "Sandboxes that are directories of this machine.", author: "Test", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "./worker.js" },
    environmentDrivers: [{ driverKey: "loopback", kind: "sandbox_provider", displayName: "Loopback sandbox", description: "A directory of this machine.",
      supportsReusableLeases: true, sandboxCapabilities: { runnerWebSocketIngress: true }, configSchema: { type: "object", properties: {} } }] })};\n`);
  await writeFile(join(directory, "worker.js"), `
import { execFileSync, spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { open } from "node:fs/promises";
import { connect } from "node:net";
import { dirname } from "node:path";
import { createServer } from "node:tls";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";
// A lease id is "<environment>.<run>". Each new sandbox of an environment has the same paths, as a hosted one has, so a conversation
// from the last one can go on in it. The file "lease" names the sandbox that is there now.
const box = id => ${JSON.stringify(boxes)} + "/" + id.split(".")[0];
const there = id => existsSync(box(id) + "/lease") && readFileSync(box(id) + "/lease", "utf8") === id;
const lease = (id, cwd) => ({ providerLeaseId: id, metadata: { provider: "loopback", remoteCwd: cwd || box(id) + "/work" } });
function remove(id) {
  if (!existsSync(box(id))) return;
  // Some of the Runner's directories are read-only.
  execFileSync("chmod", ["-R", "u+w", box(id)]);
  rmSync(box(id), { recursive: true, force: true });
}
// The provider's edge: it ends TLS and passes the bytes on to the Runner's port.
let edge;
const endpoint = () => edge ??= new Promise((resolve, reject) => {
  const listener = createServer({ key: readFileSync(${JSON.stringify(key)}), cert: readFileSync(${JSON.stringify(certificate)}) }, front => {
    const back = connect(${runnerPort}, "127.0.0.1");
    front.pipe(back).pipe(front);
    front.on("error", () => back.destroy());
    back.on("error", () => front.destroy());
  });
  listener.once("error", reject);
  listener.listen(0, "127.0.0.1", () => resolve(listener.address().port));
});
// The server's directory and the sandbox's are both on this machine, so a transfer is the same in either direction.
const sync = async ({ operations, lease }) => ({ operations: operations.map(({ operationId, files, postUploadCommands }) => {
  let bytesTransferred = 0;
  for (const { sourcePath, targetPath, kind, mode, exclude, followSymlinks } of files) {
    if (kind === "directory") {
      mkdirSync(targetPath, { recursive: true });
      const archive = execFileSync("tar", ["-C", sourcePath, ...(followSymlinks ? ["-h"] : []), ...(exclude ?? []).map(name => "--exclude=" + name),
        "-cf", "-", "."], { maxBuffer: 1024 ** 3 });
      execFileSync("tar", ["-C", targetPath, "-xf", "-"], { input: archive });
      bytesTransferred += archive.length;
    } else {
      mkdirSync(dirname(targetPath), { recursive: true });
      const bytes = readFileSync(sourcePath);
      rmSync(targetPath, { force: true });
      writeFileSync(targetPath, bytes, { mode: mode ?? 0o644 });
      bytesTransferred += bytes.length;
    }
  }
  for (const { command, cwd } of postUploadCommands ?? []) execFileSync("sh", ["-c", command], { cwd: cwd ?? lease.metadata.remoteCwd });
  return { operationId, filesTransferred: files.length, bytesTransferred };
}) });
const report = (id, step) => appendFileSync(${JSON.stringify(join(boxes, "operations"))}, JSON.stringify({ id, step }) + "\\n");
const runOf = id => id.split(".")[1];
// The only persistent processes in a box are the Runner and the provider. The
// provider recorded both PIDs. Never certify a stop while either is alive, or
// while a Runner that was started has not named them.
function stopped(id, step, destroy = false) {
  report(id, step);
  if (!there(id)) throw new Error("No matching lease");
  const receipt = ${JSON.stringify(join(boxes, "owned-"))} + runOf(id), named = existsSync(receipt);
  if (!named && existsSync(${JSON.stringify(join(boxes, "started-"))} + runOf(id))) throw new Error("Unknown process ownership");
  for (const pid of named ? JSON.parse(readFileSync(receipt, "utf8")) : []) {
    try { process.kill(pid, 0); throw new Error("Process still live"); }
    catch (error) { if (error.code !== "ESRCH") throw error; }
  }
  if (destroy) remove(id);
  report(id, destroy ? "destroyed" : "stopped");
  return { providerLeaseId: id, state: destroy ? "destroyed" : "stopped" };
}
// A test holds a step where it made a FIFO: the read ends when the test closes its end. The file tells the test that the step is there.
async function gate(name) {
  const path = ${JSON.stringify(join(boxes, ".."))} + "/" + name;
  if (!existsSync(path)) return;
  const pipe = await open(path);
  writeFileSync(path + ".reached", "");
  try { await pipe.readFile(); } finally { await pipe.close(); }
}
// The sandbox drops the connection while the file "break" exists, so the run fails before its Runner starts.
const lost = () => { if (existsSync(${JSON.stringify(join(boxes, "..", "break"))})) throw new Error("The connection to the sandbox was lost"); };
const plugin = definePlugin({
  onEnvironmentSyncIn: sync,
  onEnvironmentSyncOut: sync,
  async setup() {},
  async onHealth() { return { status: "ok" }; },
  async onEnvironmentValidateConfig({ config }) { return { ok: true, normalizedConfig: config }; },
  async onEnvironmentProbe() { return { ok: true, summary: "Ready" }; },
  async onEnvironmentAcquireLease({ environmentId, runId }) {
    // While the test's file "beside" exists, a new sandbox gets a directory of its own and leaves the environment's last one there.
    const id = environmentId + (existsSync(${JSON.stringify(join(boxes, "..", "beside"))}) ? "-beside" : "") + "." + runId;
    await gate("acquire");
    remove(id);
    for (const part of ["work", "home"]) mkdirSync(box(id) + "/" + part, { recursive: true });
    writeFileSync(box(id) + "/lease", id);
    return lease(id);
  },
  async onEnvironmentResumeLease({ providerLeaseId, requestedCwd }) {
    if (!there(providerLeaseId)) throw new Error("The sandbox is gone");
    await gate("reopen");
    // A hosted sandbox opens in the directory that the server asks for. Recovery refuses any other answer.
    const resumed = lease(providerLeaseId, requestedCwd);
    // The test can power-cycle the sandbox processes while retaining its files.
    const reboot = box(providerLeaseId) + "/rebooted";
    if (existsSync(reboot)) resumed.metadata.rebootedAt = readFileSync(reboot, "utf8");
    return resumed;
  },
  async onEnvironmentInspectLease({ providerLeaseId }) { return { providerLeaseId, state: there(providerLeaseId) ? "active" : "destroyed" }; },
  async onEnvironmentReleaseLease({ providerLeaseId }) { await gate("retire"); return stopped(providerLeaseId, "release", true); },
  async onEnvironmentDestroyLease({ providerLeaseId }) { await gate("retire"); return stopped(providerLeaseId, "destroy", true); },
  async onEnvironmentStopLease({ providerLeaseId }) { await gate("retire"); return stopped(providerLeaseId, "stop"); },
  async onEnvironmentRealizeWorkspace({ lease }) { return { cwd: lease.metadata.remoteCwd, metadata: { remoteCwd: lease.metadata.remoteCwd } }; },
  async onEnvironmentRunnerIngressEndpoint({ lease, path }) {
    return { kind: "authenticated_websocket", websocketUrl: "wss://127.0.0.1:" + await endpoint() + path,
      secretHeaders: [{ name: "X-Loopback-Token", value: "fixture" }], generation: lease.providerLeaseId };
  },
  async onEnvironmentExecute(input) {
    const words = [input.command, ...(input.args ?? [])].join(" ");
    // The Runner is the command that listens. The server looks for a provider pack after it claimed the run, before it opens.
    if (words.includes("--listen-port")) {
      await gate("launch");
      lost();
      writeFileSync(${JSON.stringify(join(boxes, "started-"))} + runOf(input.lease.providerLeaseId), "");
    }
    if (words.includes("/opt/paperclip-runner/provider-pack ")) {
      await gate("look");
      lost();
    }
    return execute(input);
  },
});
const execute = ({ lease, command, args, cwd, env, stdin, timeoutMs }) => new Promise((resolve, reject) => {
  const child = spawn(command, args ?? [], { cwd: cwd || lease.metadata?.remoteCwd, stdio: ["pipe", "pipe", "pipe"],
    env: { PATH: ${JSON.stringify(process.env.PATH)}, HOME: box(lease.providerLeaseId) + "/home", ...env } });
  const output = { stdout: "", stderr: "" };
  let timedOut = false;
  const timer = timeoutMs > 0 ? setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, timeoutMs) : undefined;
  for (const name of ["stdout", "stderr"]) child[name].setEncoding("utf8").on("data", text => { output[name] += text; });
  child.once("error", error => { clearTimeout(timer); reject(error); });
  child.once("close", (exitCode, signal) => { clearTimeout(timer); resolve({ exitCode: timedOut ? null : exitCode, signal, timedOut, ...output }); });
  child.stdin.on("error", () => {});
  child.stdin.end(stdin ?? "");
});
export default plugin;
runWorker(plugin, import.meta.url);
`);
  return certificate;
}
