import { appendFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport, type CapabilityRunnerdCodexTransportOptions } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

async function withRecoveringRunner(
  onRunnerReplaced: NonNullable<CapabilityRunnerdCodexTransportOptions["onRunnerReplaced"]>,
  body: (runner: { kill(diagnostic?: string): Promise<void>; restored(): number; diagnostics(): readonly string[]; failure(): unknown }) => Promise<void>,
) {
  const directory = await mkdtemp(join(tmpdir(), "runnerd-replaced-runner-"));
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(directory), stateDirectory: directory,
    lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 },
    runnerReconnectGraceMs: 5_000, onRunnerReplaced,
  });
  let failure: unknown = null;
  try {
    await bundle.transport.request("thread/start", { cwd: directory });
    void (async () => {
      for await (const _event of bundle.transport.notifications()) {}
    })().catch(error => { failure = error; });
    await body({
      async kill(diagnostic) {
        const pid = bundle.evidence().runnerPid;
        if (!pid) throw new Error("No live Runner");
        if (diagnostic) await appendFile(join(directory, "diagnostics", "runnerd.stderr.log"), diagnostic);
        process.kill(pid, "SIGKILL");
      },
      restored: () => bundle.evidence().diagnostics.filter(line => line === "runner process restored its durable PRP session").length,
      diagnostics: () => bundle.evidence().diagnostics,
      failure: () => failure,
    });
  } finally {
    await bundle.transport.close();
    await rm(directory, { recursive: true, force: true });
  }
}

it("gives the controller how a replaced runnerd ended, never what it wrote", async () => {
  const marker = "synthetic-provider-diagnostic";
  const reports: unknown[] = [];
  await withRecoveringRunner(exit => reports.push(exit), async runner => {
    await runner.kill(`paperclip-runnerd: Codex provider failed: ${marker}`);
    await vi.waitFor(() => expect(runner.restored()).toBe(1), { timeout: 5_000 });
    expect(reports).toEqual([{ code: null, signal: "SIGKILL" }]);
    expect(runner.diagnostics().some(line => line.includes(marker))).toBe(true);
    expect(runner.failure()).toBeNull();
  });
}, 20_000);

it("keeps watching the replacement when reporting how its predecessor ended throws", async () => {
  let reports = 0;
  await withRecoveringRunner(() => { reports += 1; throw new Error("reporting failed"); }, async runner => {
    await runner.kill();
    await vi.waitFor(() => expect(reports).toBe(1), { timeout: 5_000 });
    await runner.kill();
    await vi.waitFor(() => expect(runner.restored()).toBe(2), { timeout: 5_000 });
    expect(reports).toBe(2);
    expect(runner.failure()).toBeNull();
  });
}, 20_000);
