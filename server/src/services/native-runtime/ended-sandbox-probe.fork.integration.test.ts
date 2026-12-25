import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, companies, environmentLeases, environments, heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, processAlive, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { environmentRoutes } from "../../routes/environments.js";
import { createRunnerdCodexTransport, type RunnerProcessHandle } from "../../vendor/paperclip-runner/index.js";
import { environmentService } from "../environments.js";
import { SANDBOX_STOP_AND_RETAIN_KEY } from "../sandbox-stop-and-retain.js";
import { endRunSandboxUse, RunSandboxLeftError, runSandboxTarget } from "../run-sandbox-use.fork.js";
import { createRemoteRunnerProcessLauncher, detachNativeSessionsForRestart } from "./native-session-executor.js";
import { sandboxRest } from "./sandbox-rest.fork.js";

// Only the command transport is local. Use the real lease, server routes, process launcher and monitor.
describeEmbeddedPostgres("leaving a sandbox after losing a run", () => {
  const fixture = nativeRestartFixture();

  async function allocation(label: string) {
    const run = await fixture.seedRun(label), { db, runId } = run;
    const { companyId, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, runId), environmentId = randomUUID(), providerLeaseId = randomUUID();
    await mkdir(root);
    await db.insert(environments).values({ id: environmentId, driver: "sandbox", name: label, config: {} });
    const service = environmentService(db);
    const lease = await service.acquireLease({ companyId, environmentId, heartbeatRunId: runId, provider: "first", providerLeaseId });
    const orders: string[] = [];
    const execute: CommandManagedRuntimeRunner["execute"] = input => new Promise((resolve, reject) => {
      orders.push(input.args?.[2] ?? input.command);
      execFile(input.command, input.args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env }, timeout: input.timeoutMs },
        (error, stdout, stderr) => {
          if (error && typeof error.code !== "number") return reject(error);
          resolve({ exitCode: error ? Number(error.code) : 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt: null });
        });
    });
    async function use(row: typeof lease) {
      const target = await runSandboxTarget(db, row, { kind: "remote", transport: "sandbox", remoteCwd: root, environmentId,
        leaseId: row.id, sandboxLeaseAcquisition: { outcome: "created", providerLeaseId }, runner: { execute } });
      if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) throw new Error("missing sandbox target");
      return { target, runner: target.runner };
    }
    const leave = async () => {
      await service.releaseLease(lease.id, "pending_cleanup");
      const app = express();
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "operator" } as never; next(); });
      app.use("/api", environmentRoutes(db));
      const response = await request(app).get(`/api/environment-leases/${lease.id}`).expect(200);
      expect(response.body.status).toBe("pending_cleanup");
      expect(response.body.metadata?.remoteExecutionTermination).toBeUndefined();
    };
    return { ...await use(lease), root, run, lease, service, orders, use, leave };
  }

  realProcessIt.each(["company", "provider", "same use"])("equal sandbox numbers: %s", async difference => {
    const a = await allocation(difference.replace(" ", "-"));
    const { db, runId } = a.run;
    const companyId = difference === "company" ? randomUUID() : a.lease.companyId;
    if (difference === "company") await db.insert(companies).values({ id: companyId, name: "Second", issuePrefix: "SEC" });
    const agentId = randomUUID(), otherRun = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: otherRun, companyId, agentId, status: "running", invocationSource: "manual" });
    const other = await a.use(difference === "same use" ? a.lease : await a.service.acquireLease({ companyId,
      environmentId: a.lease.environmentId!, heartbeatRunId: otherRun, provider: difference === "provider" ? "second" : a.lease.provider,
      providerLeaseId: a.lease.providerLeaseId }));
    endRunSandboxUse(runId);
    await a.leave();
    const ask = (runner: CommandManagedRuntimeRunner) => runner.execute({ command: "true" });
    await expect(ask(a.runner)).rejects.toBeInstanceOf(RunSandboxLeftError);
    if (difference === "same use") await expect(ask(other.runner)).rejects.toBeInstanceOf(RunSandboxLeftError);
    else await expect(ask(other.runner)).resolves.toMatchObject({ exitCode: 0 });
    expect(a.orders).toEqual(difference === "same use" ? [] : ["true"]);
  });

  // Its watch of the Runner then takes the Runner for gone at once. Asked under the bare number, the use was never found: the watch went quiet and
  // ended only when the provider had confirmed the stop, or not at all.
  realProcessIt.each(["of this company and provider", "of another company", "of another provider"])("a sandbox that is being stopped counts as in use for a run that was lost here: a use %s", async whose => {
    const a = await allocation(`rest-${whose.split(" ").slice(1, 3).join("-")}`), { db, runId } = a.run;
    if (whose !== "of this company and provider") {
      // The run of this company goes on. The one that was lost had a sandbox with the same number.
      const lostRun = randomUUID(), other = { ...a.lease, heartbeatRunId: lostRun, ...(whose === "of another company" ? { companyId: randomUUID() } : { provider: "second" }) };
      await a.use(other);
      endRunSandboxUse(lostRun);
    } else endRunSandboxUse(runId);
    await a.service.releaseLease(a.lease.id, "pending_cleanup");
    await db.update(environmentLeases).set({ metadata: { ...a.lease.metadata, [SANDBOX_STOP_AND_RETAIN_KEY]: {}, pendingCleanupInFlight: true,
      pendingCleanupLeaseExpiresAtMs: Date.now() + 60_000 } }).where(eq(environmentLeases.id, a.lease.id));
    expect(await sandboxRest(db, { companyId: a.lease.companyId, environmentId: a.lease.environmentId!, providerLeaseId: a.lease.providerLeaseId! }))
      .toBe(whose === "of this company and provider" ? "in_use" : "stopping");
  });

  realProcessIt.each([true, false])("a refused look is not a process exit (lost: %s)", async lost => {
    const a = await allocation(lost ? "lost" : "observed"), { run, root } = a;
    const options = fixture.transportOptions(run, root), stateDirectory = join(root, "runner");
    const launch = createRemoteRunnerProcessLauncher({ target: a.target, runner: a.runner, remoteBinary: options.runnerBinary,
      runnerInstanceId: run.native.runnerInstanceId, processIdentityPath: join(stateDirectory, "runner-process.identity"),
      stateDirectory, diagnosticsDirectory: join(root, "diagnostics") });
    let handle!: RunnerProcessHandle;
    const bundle = createRunnerdCodexTransport({ ...options, runnerStateDirectory: stateDirectory,
      runnerProcessLauncher: spec => handle = launch(spec), runnerReconnectGraceMs: 120_000 });
    try {
      await bundle.transport.request("thread/start", { cwd: root });
      await waitForCondition("a real process check", () => a.orders.includes("paperclip-runner-monitor"));
      if (!lost) {
        await bundle.transport.close();
        await handle.completion;
        expect(handle.isExitConfirmed!()).toBe(true);
        return;
      }
      await detachNativeSessionsForRestart([run.runId], undefined, { ownerLost: true });
      await a.leave();
      const count = a.orders.length;
      await bundle.detachControllerForRestart();
      handle.requestExitVerification!();
      const outcome = await handle.completion.catch(error => error);
      expect(processAlive(handle.child.pid!)).toBe(true);
      expect(a.orders).toHaveLength(count);
      expect(handle.isExitConfirmed!()).toBe(false);
      expect(outcome).toBeInstanceOf(RunSandboxLeftError);
    } finally {
      await bundle.detachControllerForRestart();
      await stopOwnedProcessGroup(handle?.child.pid ?? null, root);
      await run.db.$client.end();
    }
  }, 120_000);
});
