import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, rm } from "node:fs/promises";
import path from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A sandbox provider whose sandbox is a folder `<config.root>/box-<creation operation>`: it
// exists as long as the sandbox does, so a test sees from outside what is left. Its
// commands and lines are real processes on this machine. `config.fault` for the failure cases:
//   "refuse-removal"   every removal fails, with `config.secret` in the error and on stderr
//   "keep"             a removal answers, but the sandbox stays
//   "mix-up"           a removal and a look at any sandbox act on the first one
//   "lose-answer"      the second sandbox is made, but its creation answers with an error
//   "hide"             the same, and nobody can find that sandbox any more
//   "find-first"       the same, and a look for it answers with the first sandbox
// With DIE_AT_LINE=n in its environment, this worker dies when its n-th line opens; with
// DIE_AT_START=text it writes that text to stderr and never starts.
let context, opened = 0;
const lines = new Map(); // host route id -> its process
const sessionOf = (hostRouteId) => `session-of-${hostRouteId}`;
const folder = (config, id) => path.join(config.root, config.fault === "mix-up" ? firstOf(id) : id);
const firstOf = (id) => id.replace(/\d+$/, "1");
const lost = (config) => ["lose-answer", "hide", "find-first"].includes(config.fault);
if (process.env.DIE_AT_START) { console.error(process.env.DIE_AT_START); process.exit(1); }
const start = (command, args, options = {}) => spawn(command, args, { ...options, env: { PATH: process.env.PATH, HOME: process.env.HOME, ...options.env } });

runWorker(definePlugin({
  async setup(ctx) { context = ctx; },
  async onEnvironmentAcquireLease({ config, requestedCwd, creationOperationId }) {
    const providerLeaseId = `box-${creationOperationId}`;
    await Promise.all([mkdir(path.join(config.root, providerLeaseId), { recursive: true }), mkdir(requestedCwd, { recursive: true })]);
    if (lost(config) && creationOperationId.endsWith("-2")) throw new Error("the answer was lost");
    return { providerLeaseId, metadata: { remoteCwd: requestedCwd } };
  },
  async onEnvironmentDestroyLease({ config, providerLeaseId }) {
    if (config.fault === "refuse-removal") {
      console.error(`refused for ${config.secret}`);
      throw new Error(`the provider refused the removal for ${config.secret}`);
    }
    if (config.fault !== "keep") await rm(folder(config, providerLeaseId), { recursive: true, force: true });
  },
  async onEnvironmentInspectLease({ config, providerLeaseId, creationOperation }) {
    if (creationOperation) {
      const made = config.fault === "find-first" ? firstOf(`box-${creationOperation.id}`) : `box-${creationOperation.id}`;
      if (config.fault === "hide" || !existsSync(folder(config, made))) throw new Error("no such creation");
      return { providerLeaseId: made, state: "unknown", creationLease: { providerLeaseId: made } };
    }
    return { providerLeaseId: config.fault === "mix-up" ? firstOf(providerLeaseId) : providerLeaseId, state: existsSync(folder(config, providerLeaseId)) ? "active" : "destroyed" };
  },
  async onEnvironmentExecute({ command, args = [], cwd, env, stdin, lease }) {
    const child = start(command, args, { cwd: cwd ?? lease.metadata.remoteCwd, env });
    let stdout = "", stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.stdin.on("error", () => {});
    child.stdin.end(stdin);
    const exitCode = await new Promise((resolve, reject) => { child.on("error", reject); child.on("close", resolve); });
    return { exitCode, timedOut: false, stdout, stderr };
  },
  async onDuplexChannelOpen({ hostRouteId, command }) {
    if (++opened === Number(process.env.DIE_AT_LINE)) process.exit(1);
    const workerSessionId = sessionOf(hostRouteId), child = start(command[0], command.slice(1));
    lines.set(hostRouteId, child);
    child.stdin.on("error", () => {});
    child.stdout.on("data", (chunk) => context.duplexChannel.data(hostRouteId, workerSessionId, new Uint8Array(chunk)));
    child.on("close", (code) => context.duplexChannel.exit(hostRouteId, workerSessionId, code));
    return { hostRouteId, workerSessionId };
  },
  async onDuplexChannelWrite({ hostRouteId, data }) { lines.get(hostRouteId)?.stdin.write(Buffer.from(data, "base64")); },
  async onDuplexChannelStop({ hostRouteId }) { lines.get(hostRouteId)?.kill(); },
  async onDuplexChannelClose({ hostRouteId }) {
    lines.get(hostRouteId)?.kill();
    lines.delete(hostRouteId);
    return { hostRouteId, workerSessionId: sessionOf(hostRouteId) };
  },
}), import.meta.url);
