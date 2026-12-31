// Test only. A local folder is the computer. While the file named by `holdFile`
// exists, a start is refused the way a provider out of capacity refuses one:
// HTTP 503, and, when the file holds a number, a time that many seconds ahead
// before which it starts nothing.
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { definePlugin, runWorker } from "../../../../packages/plugins/sdk/dist/index.js";

const roots = new Map();

async function refuseWhileHeld(holdFile) {
  if (!holdFile || !existsSync(holdFile)) return;
  const refusal = (await readFile(holdFile, "utf8")).trim();
  if (refusal === "no machine") throw new Error("No machine of the requested size is available");
  const seconds = Number(refusal);
  throw Object.assign(new Error("No computer is free"), {
    status: 503,
    ...(seconds > 0 ? { unavailableUntil: new Date(Date.now() + seconds * 1000).toISOString() } : {}),
  });
}

async function lease(providerLeaseId) {
  let root = roots.get(providerLeaseId);
  if (!root) {
    root = await mkdtemp(path.join(os.tmpdir(), "paperclip-no-computer-"));
    await mkdir(path.join(root, "workspace"));
    roots.set(providerLeaseId, root);
  }
  return { providerLeaseId, metadata: { remoteCwd: path.join(root, "workspace") } };
}

async function remove({ providerLeaseId }) {
  const root = providerLeaseId && roots.get(providerLeaseId);
  roots.delete(providerLeaseId);
  if (root) await rm(root, { recursive: true, force: true });
}

const plugin = definePlugin({
  async setup() {},
  async onEnvironmentValidateConfig({ config }) {
    return { ok: true, normalizedConfig: { ...config } };
  },
  async onEnvironmentProbe() {
    return { ok: true, summary: "Ready." };
  },
  async onEnvironmentAcquireLease({ config, runId }) {
    await refuseWhileHeld(config.holdFile);
    return lease(`no-computer://${runId}`);
  },
  async onEnvironmentResumeLease({ providerLeaseId }) {
    return lease(providerLeaseId);
  },
  async onEnvironmentInspectLease({ providerLeaseId }) {
    return { providerLeaseId, state: roots.has(providerLeaseId) ? "active" : "destroyed" };
  },
  onEnvironmentReleaseLease: remove,
  onEnvironmentDestroyLease: remove,
  async onEnvironmentRealizeWorkspace({ lease: held }) {
    return { cwd: held.metadata.remoteCwd };
  },
  async onEnvironmentExecute({ command, args = [], cwd, env = {}, stdin, timeoutMs }) {
    return await new Promise((resolve, reject) => {
      const child = spawn(command, args, {
        cwd: cwd || process.cwd(),
        // The server's own Node, for the fixture agent and the callback bridge.
        env: { ...env, PATH: `${path.dirname(process.execPath)}:${env.PATH ?? "/usr/local/bin:/usr/bin:/bin"}` },
        stdio: ["pipe", "pipe", "pipe"],
        timeout: timeoutMs ?? 300_000,
      });
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (chunk) => { stdout += chunk; });
      child.stderr.on("data", (chunk) => { stderr += chunk; });
      child.on("error", reject);
      child.on("close", (code, signal) => resolve({ exitCode: code, signal, timedOut: signal === "SIGTERM", stdout, stderr }));
      child.stdin.on("error", () => {}); // a command that ends without reading
      child.stdin.end(stdin ?? "");
    });
  },
});

export default plugin;
runWorker(plugin, import.meta.url);
