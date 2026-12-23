import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import path from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A sandbox provider whose sandbox is a folder `<config.root>/<lease id>`: it exists as
// long as the sandbox does, so a test sees from outside what is left. Its commands and
// lines are real processes on this machine. Config for the failure cases:
//   refuseRemoval: true     every removal fails
//   keepAfterRemoval: true a removal answers, but the sandbox stays
// With DIE_AT_LINE=n in its environment, this worker dies when its n-th line opens.
let context, opened = 0;
const lines = new Map(); // host route id -> its process
const sessionOf = (hostRouteId) => `session-of-${hostRouteId}`;
const folder = (config, id) => path.join(config.root, id);
const start = (command, args, options = {}) => spawn(command, args, { ...options, env: { PATH: process.env.PATH, HOME: process.env.HOME, ...options.env } });

runWorker(definePlugin({
  async setup(ctx) { context = ctx; },
  async onEnvironmentAcquireLease({ config, requestedCwd }) {
    const providerLeaseId = `box-${randomUUID()}`;
    await Promise.all([mkdir(folder(config, providerLeaseId), { recursive: true }), mkdir(requestedCwd, { recursive: true })]);
    return { providerLeaseId, metadata: { remoteCwd: requestedCwd } };
  },
  async onEnvironmentDestroyLease({ config, providerLeaseId }) {
    if (config.refuseRemoval) throw new Error("the provider refused the removal");
    if (!config.keepAfterRemoval) await rm(folder(config, providerLeaseId), { recursive: true, force: true });
  },
  async onEnvironmentInspectLease({ config, providerLeaseId }) {
    return { providerLeaseId, state: existsSync(folder(config, providerLeaseId)) ? "active" : "destroyed" };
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
