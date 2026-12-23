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
 * prints FAIL and exits 1. It names every sandbox it could not remove, and every creation
 * whose sandbox it could not find. Whatever a provider says can hold a credential, so
 * the script prints none of it: of an error only its kind, and the server's logger, which
 * repeats what the plugin writes, stays silent.
 *
 * Ctrl-C, SIGTERM and SIGHUP end it with the same clean-up and FAIL. That can take some
 * minutes; ending it with SIGKILL leaves its sandboxes to the provider's own time limit.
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
import { readEnvironmentCreationCleanupError } from "@paperclipai/plugin-sdk";
import { startAdapterExecutionTargetPaperclipBridge } from "../../packages/adapter-utils/src/execution-target.js";

process.env.PAPERCLIP_LOG_LEVEL = "silent"; // Read when the logger loads, so before the manager is imported.
const { createPluginWorkerManager } = await import("../src/services/plugin-worker-manager.js");

const number = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const COUNT = number("COUNT", 4200), BOXES = number("BOXES", 3), LINES_PER_BOX = number("LINES_PER_BOX", 4), REMOVE_TRIES = number("REMOVE_TRIES", 60);
const LIMIT_MS = 55 * 60_000; // The manager ends every line after 60 minutes.
const BUFFER_KIB = 4096;
const local = path.join(import.meta.dirname, "../src/__tests__/fixtures/local-sandbox.fork");
const file = (name: string) => process.env.PROVIDER_DIR ? path.resolve(process.env.PROVIDER_DIR, "dist", `${name}.js`) : path.join(local, `${name}.mjs`);
const temporary = process.env.PROVIDER_DIR ? null : mkdtempSync(path.join(os.tmpdir(), "line-proof-"));
const cwd = process.env.BOX_CWD ?? (temporary ? path.join(temporary, "workspace") : "/home/user/paperclip-workspace");
const driverKey = process.env.DRIVER_KEY ?? "local-sandbox";
const scope = { driverKey, companyId: "line-proof", environmentId: "line-proof" }, run = `line-proof-${Date.now()}`;
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const memory = () => { globalThis.gc?.(); return Math.round(process.memoryUsage().arrayBuffers / 1024); };

/** What this script itself found wrong. Its text is safe to print; that of any other error is not. */
class Finding extends Error {}
const faults: string[] = [];
const fault = (what: string, error?: unknown) => {
  const why = error instanceof Finding ? error.message : error instanceof Error ? error.name : error === undefined ? "" : "error";
  faults.push(why ? `${what} (${why})` : what);
  console.error(faults.at(-1));
};
const settings = (name: string): Record<string, any> => {
  try { return JSON.parse(process.env[name] ?? "{}"); } catch { throw new Finding(`${name} is not valid JSON`); }
};

const manager = createPluginWorkerManager(), state = new Map<string, unknown>(), leases: any[] = [];
const key = (p: any) => JSON.stringify([p.scopeKind, p.scopeId, p.namespace, p.stateKey]);
let config: Record<string, any> = {}, worker: Awaited<ReturnType<typeof manager.startWorker>>;
let bridge: Awaited<ReturnType<typeof startAdapterExecutionTargetPaperclipBridge>> = null, closed = 0, asked = 0, answered = 0;
const call = (method: string, params: object): Promise<any> => worker.call(method as any, { ...scope, config, ...params } as any);
const execute = (lease: any, input: object) => call("environmentExecute", { lease, ...input });
const open = (lease: any, command: readonly string[]) => worker.openDuplexChannel({ ...scope, providerLeaseId: lease.providerLeaseId, command: [...command] });
const isNew = (id: unknown) => typeof id === "string" && id !== "" && leases.every((other) => other.providerLeaseId !== id);

/**
 * A creation without an answer can still have made a sandbox. Find it by its operation, and
 * check the answer as the server's own recovery does, so that it is removed like the others.
 */
async function recover(id: string, failure: unknown): Promise<void> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      let cleanup = readEnvironmentCreationCleanupError(failure), lease: any = null, answeredFor = cleanup?.providerLeaseId;
      if (!cleanup) {
        const seen = await call("environmentInspectLease", { providerLeaseId: id, creationOperation: { id, runId: id } });
        answeredFor = seen.providerLeaseId;
        lease = seen.creationLease ?? null;
        cleanup = readEnvironmentCreationCleanupError({ data: { schema: "paperclip/environment-creation-cleanup/v1", cleanup: seen.creationCleanup } });
      }
      if (!lease && !cleanup) throw new Finding("the provider named no sandbox for it");
      const found = lease ?? { providerLeaseId: cleanup!.providerLeaseId, metadata: { failedCreateCleanup: cleanup } };
      const ours = lease || (cleanup!.companyId === scope.companyId && cleanup!.environmentId === scope.environmentId && cleanup!.runId === id && cleanup!.attemptId === id);
      if (!ours || found.providerLeaseId !== answeredFor || !isNew(found.providerLeaseId)) throw new Finding("the provider answered for another sandbox");
      leases.push(found);
      return;
    } catch (error) {
      if (attempt >= REMOVE_TRIES) return fault(`SANDBOX MAY BE LEFT, look for creation ${id} at the provider`, error);
      await pause(2_000);
    }
  }
}

/** Ask for the removal and then read the sandbox back, until it is stopped or gone. The manager restarts a worker that died, after a pause. */
async function remove(lease: any): Promise<void> {
  const exact = { providerLeaseId: lease.providerLeaseId, leaseMetadata: lease.metadata };
  for (let attempt = 1; ; attempt += 1) {
    try {
      await call("environmentDestroyLease", exact);
      const { providerLeaseId, state } = await call("environmentInspectLease", exact);
      if (providerLeaseId !== lease.providerLeaseId) throw new Finding("the provider answered for another sandbox");
      if (state !== "destroyed" && state !== "stopped") throw new Finding("the provider still reports it");
      console.log(`sandbox ${lease.providerLeaseId} is ${state}`);
      return;
    } catch (error) {
      if (attempt >= REMOVE_TRIES) return fault(`SANDBOX LEFT, remove it by hand: ${lease.providerLeaseId}`, error);
      await pause(2_000);
    }
  }
}

async function prove(): Promise<void> {
  config = { ...(temporary ? { root: temporary } : {}), ...settings("PROVIDER_CONFIG") };
  const env = { PATH: process.env.PATH!, HOME: process.env.HOME!, ...settings("WORKER_ENV") };
  const { default: manifest } = await import(pathToFileURL(file("manifest")).href);
  worker = await manager.startWorker("line-proof", {
    entrypointPath: file("worker"), manifest, config: {}, apiVersion: 1, execArgv: ["--import", import.meta.resolve("tsx")], env,
    instanceInfo: { instanceId: "line-proof", hostVersion: "0.0.0" },
    hostHandlers: {
      "state.get": async (p: any) => state.get(key(p)) ?? null,
      "state.set": async (p: any) => { state.set(key(p), p.value); return null; },
      "state.delete": async (p: any) => { state.delete(key(p)); return null; },
    } as any,
  });
  const api = http.createServer((request, response) => { response.end(request.url); }); // Answers each request with its own path.
  await new Promise<void>((resolve) => api.listen(0, "127.0.0.1", resolve));
  for (let box = 1; box <= BOXES && !faults.length; box += 1) {
    const creationOperationId = `${run}-${box}`;
    let lease: any;
    try {
      lease = await call("environmentAcquireLease", { runId: creationOperationId, creationOperationId, issueId: "line-proof", agentId: "line-proof", adapterType: "paperclip_runner", requestedCwd: cwd });
      if (!isNew(lease?.providerLeaseId)) throw new Finding("the provider named no new sandbox");
    } catch (error) {
      await recover(creationOperationId, error);
      throw error;
    }
    leases.push(lease);
    console.log(`sandbox ${lease.providerLeaseId} is made`);
    await execute(lease, { command: "true" });
  }
  if (faults.length) return;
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
  if (bridge?.env.PAPERCLIP_API_BRIDGE_MODE !== "http2_v1") throw new Finding("the bridge did not get a line");
  const { env: held, readRunDisposition } = bridge, from = Date.now(), pid = worker.diagnostics().pid;
  // One round trip on the held line: a program in the first sandbox asks, this process answers.
  const ask = async () => {
    const want = `/api/issues/held-${++asked}/runs`;
    const program = `fetch(process.env.U+${JSON.stringify(want)},{headers:{authorization:"Bearer "+process.env.K}}).then(r=>r.text()).then(t=>process.stdout.write(t))`;
    const got = await execute(leases[0], { command: "node", args: ["-e", program], env: { U: held.PAPERCLIP_API_URL, K: held.PAPERCLIP_API_KEY } });
    if (got.stdout !== want) throw new Finding(`request ${asked} got another answer, exit code ${Number(got.exitCode)}`);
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
    const ended = await Promise.race([line.wait(), pause(60_000)]) as { exitCode: number | null } | undefined;
    if (ended?.exitCode !== 0) throw new Finding("a short line failed");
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
}

/** Every way out ends here: a finished proof, an error, a signal. */
async function end(): Promise<never> {
  bridge?.markOrderlyCompletion?.();
  await bridge?.stop().catch((error) => fault("the bridge did not stop", error));
  await Promise.all(leases.map(remove)); // Each on its own, so one that stays does not keep the others.
  await manager.stopAll().catch((error) => fault("the worker did not stop", error));
  if (temporary) rmSync(temporary, { recursive: true, force: true });
  const passed = faults.length === 0 && closed === COUNT && answered === asked;
  console.log(passed ? "PASS" : `FAIL: ${faults.join("; ") || "not every close or answer was seen"}`);
  process.exit(passed ? 0 : 1);
}

for (const stream of [process.stdout, process.stderr]) stream.on("error", () => {}); // A closed terminal must not stop the clean-up.
// A fault ends the proof at its next step, so a creation under way still gets its answer.
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) process.on(signal, () => fault(`stopped by ${signal}, cleaning up`));
for (const event of ["uncaughtException", "unhandledRejection"]) process.on(event, (error) => fault("an error nobody handled", error));
await prove().catch((error) => fault("the proof stopped", error));
await end();
