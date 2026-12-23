/**
 * Proof that one bridge keeps its line while its plugin worker closes thousands of
 * others: this server's own plugin worker manager and HTTP/2 bridge, a built sandbox
 * provider plugin as the worker, and that provider's sandboxes.
 *
 *   cd server && PROVIDER_DIR=<plugin folder> DRIVER_KEY=<its driver key> \
 *     PROVIDER_CONFIG='<its environment config, as JSON>' npx tsx --expose-gc scripts/duplex-line-proof.ts
 *
 * Without PROVIDER_DIR it uses the local provider of the tests, which runs the
 * sandbox's commands on this machine, in a temporary folder.
 *
 * It holds one bridge in the first sandbox, closes COUNT (4200) other lines, and asks
 * over the held line all the time and once more after the last close. It prints PASS and
 * exits 0 only when every request was answered, the worker and the line stayed the
 * same, closed lines kept no memory (read from 1000 lines on, between close 500 and
 * the last), and the provider confirms every sandbox as stopped or gone. Anything else
 * prints FAIL and exits 1. It names every sandbox it could not remove.
 *
 * Stopped is enough, because some providers never delete a sandbox: a removal stops it
 * and keeps its files. In the plugin protocol both states mean that execution has
 * ended (PluginEnvironmentTerminationReceipt), so nothing runs on. A sandbox reported
 * as active or unknown fails the proof.
 *
 * Optional: BOXES (3) sandboxes, LINES_PER_BOX (4), REMOVE_TRIES (60) per sandbox, 2 s apart, BOX_CWD,
 * WORKER_ENV (JSON, more environment for the worker).
 */
import { mkdtempSync, rmSync } from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { startAdapterExecutionTargetPaperclipBridge } from "../../packages/adapter-utils/src/execution-target.js";
import { createPluginWorkerManager } from "../src/services/plugin-worker-manager.js";

const number = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const COUNT = number("COUNT", 4200), BOXES = number("BOXES", 3), LINES_PER_BOX = number("LINES_PER_BOX", 4), REMOVE_TRIES = number("REMOVE_TRIES", 60);
const LIMIT_MS = 55 * 60_000; // The manager ends every line after 60 minutes.
const BUFFER_KIB = 4096;
const local = path.join(import.meta.dirname, "../src/__tests__/fixtures/local-sandbox.fork");
const file = (name: string) => process.env.PROVIDER_DIR ? path.resolve(process.env.PROVIDER_DIR, "dist", `${name}.js`) : path.join(local, `${name}.mjs`);
const temporary = process.env.PROVIDER_DIR ? null : mkdtempSync(path.join(os.tmpdir(), "line-proof-"));
const config = { ...(temporary ? { root: temporary } : {}), ...JSON.parse(process.env.PROVIDER_CONFIG ?? "{}") }, driverKey = process.env.DRIVER_KEY ?? "local-sandbox";
const cwd = process.env.BOX_CWD ?? (temporary ? path.join(temporary, "workspace") : "/home/user/paperclip-workspace");
const scope = { driverKey, companyId: "line-proof", environmentId: "line-proof" }, run = `line-proof-${Date.now()}`;
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const memory = () => { globalThis.gc?.(); return Math.round(process.memoryUsage().arrayBuffers / 1024); };

const faults: string[] = [];
const fault = (what: string, error?: unknown) => { faults.push(what); console.error(`${what}${error === undefined ? "" : `: ${String(error).slice(0, 400)}`}`); };

const state = new Map<string, unknown>(), key = (p: any) => JSON.stringify([p.scopeKind, p.scopeId, p.namespace, p.stateKey]);
const manager = createPluginWorkerManager();
const { default: manifest } = await import(pathToFileURL(file("manifest")).href);
const worker = await manager.startWorker("line-proof", {
  entrypointPath: file("worker"), manifest, config: {}, apiVersion: 1, execArgv: ["--import", import.meta.resolve("tsx")],
  env: { PATH: process.env.PATH!, HOME: process.env.HOME!, ...JSON.parse(process.env.WORKER_ENV ?? "{}") },
  instanceInfo: { instanceId: "line-proof", hostVersion: "0.0.0" },
  hostHandlers: {
    "state.get": async (p: any) => state.get(key(p)) ?? null,
    "state.set": async (p: any) => { state.set(key(p), p.value); return null; },
    "state.delete": async (p: any) => { state.delete(key(p)); return null; },
  } as any,
});
const call = (method: string, params: object): Promise<any> => worker.call(method as any, { ...scope, config, ...params } as any);
const execute = (lease: any, input: object) => call("environmentExecute", { lease, ...input });
const open = (lease: any, command: readonly string[]) => worker.openDuplexChannel({ ...scope, providerLeaseId: lease.providerLeaseId, command: [...command] });

/** Ask for the removal and then read the sandbox back, until it is stopped or gone. The manager restarts a worker that died, after a pause. */
async function remove(lease: any): Promise<void> {
  const exact = { providerLeaseId: lease.providerLeaseId, leaseMetadata: lease.metadata };
  for (let attempt = 1; ; attempt += 1) {
    try {
      await call("environmentDestroyLease", exact);
      const { state } = await call("environmentInspectLease", exact);
      if (state !== "destroyed" && state !== "stopped") throw new Error(`the provider reports it as ${state}`);
      console.log(`sandbox ${lease.providerLeaseId} is ${state}`);
      return;
    } catch (error) {
      if (attempt >= REMOVE_TRIES) return fault(`SANDBOX LEFT, remove it by hand: ${lease.providerLeaseId}`, error);
      await pause(2_000);
    }
  }
}

const api = http.createServer((request, response) => { response.end(request.url); }); // Answers each request with its own path.
await new Promise<void>((resolve) => api.listen(0, "127.0.0.1", resolve));
const leases: any[] = [];
let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null, closed = 0, asked = 0, answered = 0;
try {
  for (let box = 1; box <= BOXES; box += 1) {
    const creationOperationId = `${run}-${box}`;
    leases.push(await call("environmentAcquireLease", { runId: creationOperationId, creationOperationId, issueId: "line-proof", agentId: "line-proof", adapterType: "paperclip_runner", requestedCwd: cwd })
      .catch((error) => { throw new Error(`no answer for the new sandbox of ${creationOperationId}, check at the provider that none is left: ${error}`); }));
    await execute(leases.at(-1), { command: "true" });
  }
  bridge = await startAdapterExecutionTargetPaperclipBridge({
    runId: "held", adapterKey: "held", hostApiToken: "not-a-credential", hostApiUrl: `http://127.0.0.1:${(api.address() as { port: number }).port}`,
    runtimeRootDir: `${cwd}/.line-proof`, enableSandboxDuplexBridge: true, timeoutSec: 3600, onLog: async () => {},
    target: {
      kind: "remote", transport: "sandbox", providerKey: driverKey, remoteCwd: cwd, streamRunLogs: false, effectiveCapabilities: { duplexCommandStream: true },
      runner: {
        execute: (input: object) => execute(leases[0], input),
        openDuplexChannel: async ({ command }: { command: readonly string[] }) => {
          const line = await open(leases[0], command);
          return { write: line.write, onData: line.onData, onExit: (next: (exit: any) => void) => void line.wait().then(next), stop: line.kill, close: line.close };
        },
      },
    },
  } as any);
  if (bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") throw new Error("the bridge did not get a line");
  const { env, readRunDisposition } = bridge, from = Date.now(), pid = worker.diagnostics().pid;
  // One round trip on the held line: a program in the first sandbox asks, this process answers.
  const ask = async () => {
    const want = `/api/issues/held-${++asked}/runs`;
    const program = `fetch(process.env.U+${JSON.stringify(want)},{headers:{authorization:"Bearer "+process.env.K}}).then(r=>r.text()).then(t=>process.stdout.write(t))`;
    const got = await execute(leases[0], { command: "node", args: ["-e", program], env: { U: env.PAPERCLIP_API_URL, K: env.PAPERCLIP_API_KEY } });
    if (got.stdout !== want) throw new Error(`request ${asked} after ${closed} closes got ${JSON.stringify(got).slice(0, 300)}`);
    answered += 1;
  };
  await ask();
  let begun = 0, early = 0;
  const loop = async (more: () => boolean, work: () => Promise<void>) => {
    while (!faults.length && more()) {
      try { await work(); } catch (error) { fault(`after ${closed} closes`, error); }
      if (Date.now() - from > LIMIT_MS) fault(`only ${closed} closes in the time a line may live`);
    }
  };
  const churn = (lease: any) => loop(() => begun < COUNT, async () => {
    begun += 1;
    const line = await open(lease, ["/bin/echo", "unread"]);
    if ((await line.wait()).exitCode !== 0) throw new Error("a short line failed");
    await line.close();
    closed += 1;
    if (closed === 500) early = memory();
    if (closed % 500 === 0) console.log(`${closed} closes in ${Math.round((Date.now() - from) / 1000)} s`);
  });
  // The held line takes one of the places in the first sandbox.
  const lines = leases.flatMap((lease, box) => Array.from({ length: LINES_PER_BOX - (box ? 0 : 1) }, () => churn(lease)));
  await Promise.all([loop(() => closed < COUNT, async () => { await ask(); await pause(1_000); }), ...lines]);
  if (!faults.length) await ask();
  const now = worker.diagnostics(), grew = COUNT < 1000 ? null : memory() - early;
  if (now.pid !== pid || now.totalCrashes) fault("the worker was replaced");
  if (readRunDisposition?.().failed !== false) fault("the held line was lost");
  if (!faults.length && grew !== null && grew > BUFFER_KIB) fault(`closed lines kept ${grew} KiB`);
  console.log(JSON.stringify({ closed, asked, answered, minutes: Math.round((Date.now() - from) / 6_000) / 10, bufferGrowthKiB: grew }));
} catch (error) {
  fault("the proof stopped", error);
}
bridge?.markOrderlyCompletion?.();
await bridge?.stop().catch((error) => fault("the bridge did not stop", error));
await Promise.all(leases.map(remove)); // Each on its own, so one that stays does not keep the others.
await manager.stopAll().catch((error) => fault("the worker did not stop", error));
if (temporary) rmSync(temporary, { recursive: true, force: true });
const passed = faults.length === 0 && closed === COUNT && answered === asked;
console.log(passed ? "PASS" : `FAIL: ${faults.join("; ") || "not every close or answer was seen"}`);
process.exit(passed ? 0 : 1);
