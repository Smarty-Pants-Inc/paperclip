// test-budget:allow-standalone-db: isolate the controller clock while a real PRP connection is open.
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { connectSyntheticRunner, type SyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import { createRunnerdCodexTransport, type DurablePrpControlPlane, type RunnerProcessHandle } from "../vendor/paperclip-runner/index.js";

// A relaunch of the same run reopens Pi behind runner.drain, not run.attach. The command carries both limits;
// measure which one the controller actually uses, not just which numbers it sent.
describeEmbeddedPostgres("Pi relaunch while the sandbox disk is coming back", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each([["absent", 60_000], ["1", 162_000]] as const)("startStopVersion %s: wait %i ms for the drain", async (version, limit) => {
    const run = await fixture.seedRun(`DRAIN-${version}`);
    const root = join(fixture.current.runtimeRoot, run.runId), command = join(root, "pi");
    await mkdir(root);
    // The first turn completes. On relaunch Pi never answers thread/resume.
    const quote = (s: string) => `'${s.replaceAll("'", "'\\''")}'`;
    await writeFile(command, `#!/bin/sh\ngrep --line-buffered -v '"thread/resume"' | ${quote(fakeCodexAppServer)} --state-file ${quote(join(root, "pi.json"))} --durable-turn-ids\n`, { mode: 0o700 });
    const options = fixture.transportOptions(run, root);
    const earlier = version === "absent" ? process.env.PAPERCLIP_TEST_OLDER_RUNNERD : undefined;
    let core!: DurablePrpControlPlane;
    const launch = { ...options, provider: "pi_rpc" as const, piProxyPath: command, piRpcModel: "example/model",
      runnerBinary: earlier ?? options.runnerBinary, codexArgs: [], controlPlaneRegistration: (authority: DurablePrpControlPlane) => {
        core = authority;
        return options.controlPlaneRegistration(authority);
      } };
    const first = createRunnerdCodexTransport(launch);
    try {
      await first.transport.request("thread/start", { cwd: root, model: "example/model" });
      await first.transport.request("turn/start", { input: [{ type: "text", text: "Check March." }] });
      await waitForCondition("a completed turn", () => core.store.state.committedEvents.some(e => e.eventType === "turn.completed"));
    } finally { await first.transport.close(); }

    // Without a second executable use the fixture Runner whose hello omits startStopVersion. It leaves the drain pending.
    let peer: SyntheticRunner | undefined;
    const exit = Promise.withResolvers<Awaited<RunnerProcessHandle["completion"]>>();
    const again = createRunnerdCodexTransport({ ...launch, sandboxDiskRestoring: () => true,
      runnerProcessLauncher: version === "1" || earlier ? undefined : spec => {
        const start = spec.nativeRunner!;
        if (start.connection?.mode !== "connect") throw new Error("Expected the server's PRP route");
        void connectSyntheticRunner(start.connection.connectUrl, start.ticket, start.identity,
          { version: start.runnerVersion, digest: start.runnerDigest }, core.store.state.ackedSourceSeq)
          .then(runner => { peer = runner; }, exit.reject);
        return { child: { exitCode: null, kill: () => false }, completion: exit.promise };
      } });
    let time = Date.now(), step = 0;
    const clock = vi.spyOn(Date, "now").mockImplementation(() => (time += step));
    try {
      const reopening = again.transport.request("thread/read", {}).catch((error: Error) => error);
      await vi.waitFor(() => {
        expect(core.activeRunnerConnectionCount()).toBe(1);
        expect(core.store.state.commands.at(-1)).toMatchObject({ type: "runner.drain", status: "pending",
          payload: { providerStartWaitMs: 60_000, providerStartRestoringWaitMs: 162_000 } });
      }, { timeout: 20_000 });
      const hearsStop = core.runnerHearsStopDuringStart();
      const start = time;
      // Advance in small steps: a single large jump would count as a suspended controller, not elapsed time.
      step = 200;
      const failure = await reopening;
      step = 0;
      expect(failure).toMatchObject({ message: expect.stringContaining("PRP command runner.drain timed out") });
      expect(time - start).toBeGreaterThanOrEqual(limit);
      expect(time - start).toBeLessThan(limit + 2_000);
      expect(hearsStop).toBe(version === "1");
    } finally {
      clock.mockRestore();
      peer?.close();
      exit.resolve({ code: 0, signal: null, stdout: "", stderr: "" });
      await again.transport.close().catch(() => undefined);
      await run.db.$client.end();
    }
  }, 90_000);
});
