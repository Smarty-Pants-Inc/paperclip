import { join } from "node:path";
import { heartbeatRunEvents } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { NativeSessionDiagnostics } from "./native-session-diagnostics.js";

describeEmbeddedPostgres("Runner replacement diagnostics", () => {
  const environment = nativeRestartFixture();

  realProcessIt("reports a replaced runnerd for the active run without Runner text or a disk-full reading", async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const first = await environment.seedRun("LAUNCH");
    const next = await environment.seedRun("ACTIVE", first.db);
    const { db } = first;
    const owner = { companyId, runId: first.runId, sessionScope: first.native.normalizedSessionId };
    const active = { ...owner, runId: next.runId };
    const reports: unknown[] = [];
    const writes: Promise<unknown>[] = [];
    const log = (runId: string) => async (stream: string, message: string) => {
      const write = appendHeartbeatRunEvent(db, { companyId, agentId, runId, stream, message, eventType: "log" });
      writes.push(write);
      await write;
    };
    const channel = new NativeSessionDiagnostics(owner, owner, (...report) => reports.push(report),
      () => { throw new Error("Run log write failed"); });
    const root = join(runtimeRoot, first.runId);
    const bundle = createRunnerdCodexTransport({ ...environment.transportOptions(first, root),
      controlPlaneRegistration: undefined, runnerReconnectGraceMs: 5_000,
      onRunnerReplaced: exit => channel.runnerReplaced(exit) });
    try {
      const launching = channel.activate(owner, log(first.runId));
      await bundle.transport.request("thread/start", { cwd: root, dynamicTools: [] });
      launching.retire();
      const lease = channel.activate(active, log(next.runId));
      const marker = "synthetic-diagnostic";
      channel.record(`[paperclip-runner] runnerd diagnostic: no space left on device ${marker}\n`);
      channel.runnerReplaced({ code: 1, signal: null });
      channel.runnerReplaced({ code: null, signal: `SIGKILL ${marker}` });
      expect(lease.sandboxDiskFullObserved()).toBe(true);
      lease.retire();

      const quiet = channel.activate(active, log(next.runId));
      const pid = bundle.evidence().runnerPid;
      if (!pid) throw new Error("No live Runner");
      process.kill(pid, "SIGKILL");
      await vi.waitFor(() => expect(reports).toHaveLength(3), { timeout: 10_000 });
      expect(reports).toEqual([
        [active, "runner_replaced", { exitCode: 1, signal: null }],
        [active, "runner_replaced", { exitCode: null, signal: null }],
        [active, "runner_replaced", { exitCode: null, signal: "SIGKILL" }],
      ]);
      expect(quiet.sandboxDiskFullObserved()).toBe(false);
      quiet.retire();
      await Promise.all(writes);
      const rows = await db.select().from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "log")));
      expect(rows).toHaveLength(4);
      expect(rows.every(row => row.runId === next.runId && row.stream === "stderr")).toBe(true);
      expect(rows.map(row => row.message)).toEqual(expect.arrayContaining([
        "[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended with code 1\n",
        "[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended with no exit code or signal\n",
        "[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended (signal SIGKILL)\n",
      ]));
    } finally {
      await bundle.transport.close();
      await db.$client.end();
    }
  }, 30_000);
});
