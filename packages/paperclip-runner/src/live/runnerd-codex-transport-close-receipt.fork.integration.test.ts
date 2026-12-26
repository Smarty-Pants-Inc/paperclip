import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, expectTurnStarted, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

// The receipt of a close (onCloseSettled) lets another controller take the conversation up at once, so it may only be given
// when the Runner suspended, the settled checkpoint is saved and the Runner is gone. Real Runner, real PRP socket; the provider
// is a fixture. A close without it may still say that the Runner is gone (onRunnerGone), unless its checkpoint can be saved again.
const closes = {
  "after a completed turn": { provider: [], receipts: 1, gone: 0 },
  "after a Runner that confirmed its last events only once it was asked to suspend": { provider: [], receipts: 1, gone: 0 },
  "after a failed turn": { provider: ["--fail-turn-immediately"], receipts: 1, gone: 0 },
  "after a checkpoint that was saved only the second time": { provider: [], receipts: 1, gone: 0 },
  "after a checkpoint that was never saved": { provider: [], receipts: 0, gone: 0 },
  "after the Runner was lost in its turn": { provider: ["--linger-after-turn-start"], receipts: 0, gone: 1 },
  "that could not release its route, while its controller still wrote its journal": { provider: [], receipts: 0, gone: 0 },
  "that could not release its route, and nothing else": { provider: [], receipts: 0, gone: 1 },
  "after a Runner that stopped answering, whose stop was refused": { provider: [], receipts: 0, gone: 0 },
  "that keeps the state in the caller's directory, without checkpoints": { provider: [], receipts: 1, gone: 0 },
  "that keeps the state only in its own temporary directory, which it removes": { provider: [], receipts: 0, gone: 1 },
} as const;
const refusedRelease = "that could not release its route";
const lateAnswer: keyof typeof closes = "after a Runner that confirmed its last events only once it was asked to suspend";
const refusedStop: keyof typeof closes = "after a Runner that stopped answering, whose stop was refused";

it.skipIf(process.platform === "win32").each(Object.keys(closes) as (keyof typeof closes)[])("gives a close its receipt only with a suspended Runner and a saved checkpoint: %s", async close => {
  const checkpoints = !close.startsWith("that keeps the state");
  const root = await mkdtemp(join(tmpdir(), "runner-close-receipt-"));
  const steps: string[] = [];
  let commands = () => [] as readonly { type: string }[];
  let refusedSaves = close === "after a checkpoint that was saved only the second time" ? 1
    : close === "after a checkpoint that was never saved" ? Number.POSITIVE_INFINITY : 0;
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root, ...closes[close].provider),
    stateDirectory: close === "that keeps the state only in its own temporary directory, which it removes" ? undefined : root,
    controlPlaneRegistration: !checkpoints ? undefined : async authority => {
      await authority.start();
      commands = () => authority.store.state.commands;
      return {
        release: async () => {
          if (!close.startsWith(refusedRelease)) return;
          if (closes[close].gone === 0) authority.drainPendingConnectionProcessing = () => new Promise(() => {});
          throw new Error("fixture: route release failed");
        },
        checkpoint: async settlement => {
          if (settlement === "settled" && refusedSaves-- > 0) { steps.push("save refused"); throw new Error("fixture: checkpoint storage unavailable"); }
          steps.push(`saved ${settlement}`);
        },
        ...(close === refusedStop ? { retireRunner: async () => false } : {}),
      };
    },
    onCloseSettled: () => { steps.push("receipt"); },
    onRunnerGone: () => { steps.push("gone"); },
    onCloseTimings: () => { steps.push("timings"); },
  });
  const { transport } = bundle;
  const receipts = () => steps.filter(step => step === "receipt").length;
  let runnerPid: number | null = null;
  try {
    transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    await transport.request("initialize", {});
    await transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] });
    await transport.request("turn/start", { input: [{ type: "text", text: "Finish the task." }] });
    const notifications = transport.notifications()[Symbol.asyncIterator]();
    await expectTurnStarted(notifications);
    runnerPid = bundle.evidence().runnerPid;
    expect(runnerPid).not.toBeNull();
    if (close === "after the Runner was lost in its turn") {
      process.kill(runnerPid!, "SIGKILL");
      await vi.waitFor(() => expect(bundle.evidence().runnerExited).toBe(true), { timeout: 5_000, interval: 20 });
    } else {
      for (let ended = false; !ended;) {
        const next = await notifications.next();
        expect(next.done).not.toBe(true);
        ended = next.value.method === "turn/completed";
      }
    }
    expect(steps).toEqual([]);
    if (close === refusedStop) process.kill(runnerPid!, "SIGSTOP");
    if (close === lateAnswer) process.kill(runnerPid!, "SIGSTOP");
    const closing = transport.close().then(() => "closed", error => String(error));
    if (close === lateAnswer) {
      await vi.waitFor(() => expect(commands().some(command => command.type === "runner.suspend")).toBe(true), { timeout: 20_000, interval: 5 });
      process.kill(runnerPid!, "SIGCONT");
    }
    const first = await closing;
    if (refusedSaves > 0 || close === "after a checkpoint that was saved only the second time") {
      expect(first).toContain("fixture: checkpoint storage unavailable");
      expect(receipts()).toBe(0);
      const second = await transport.close().then(() => "closed", error => String(error));
      if (refusedSaves > 0) expect(second).toContain("fixture: checkpoint storage unavailable");
      else expect(second).toBe("closed");
    } else if (close.startsWith(refusedRelease)) {
      expect(first).toContain(closes[close].gone ? "fixture: route release failed" : "Controller journal drain timed out");
      expect(bundle.evidence().runnerExited).toBe(true);
    } else expect(first).toBe("closed");
    expect(receipts()).toBe(closes[close].receipts);
    // Told just after the close, which does not wait for it.
    if (closes[close].gone) await vi.waitFor(() => expect(steps).toContain("gone"), { timeout: 5_000, interval: 10 });
    else {
      // A probe that would tell it has long answered by then.
      if (close.startsWith(refusedRelease)) await new Promise(resolve => setTimeout(resolve, 1_000));
      expect(steps).not.toContain("gone");
    }
    if (receipts() && checkpoints) expect(steps.slice(0, steps.indexOf("receipt"))).toContain("saved settled");
    else if (close !== "that could not release its route, and nothing else") expect(steps).not.toContain("saved settled");
    // What a crash stop reports as well, and why it is no receipt.
    if (close === "after the Runner was lost in its turn") expect(steps).toContain("timings");
    if (close === refusedStop) expect(bundle.evidence().runnerExited).toBe(false);
  } finally {
    refusedSaves = 0;
    if (close === lateAnswer && runnerPid) try { process.kill(runnerPid, "SIGCONT"); } catch { /* already gone */ }
    if (close === refusedStop && runnerPid) { process.kill(runnerPid, "SIGCONT"); process.kill(runnerPid, "SIGTERM"); }
    await transport.close().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);

// A controller that took a Runner over has no handle to wait on. It can only probe, and its stop signal can fail to arrive.
const takenOver = { "that ended": 1, "that still lives": 0, "that cannot be probed any more": 0 } as const;

it.skipIf(process.platform === "win32").each(Object.keys(takenOver) as (keyof typeof takenOver)[])("gives the close of a Runner taken over from another controller its receipt only when it is gone: %s", async end => {
  const root = await mkdtemp(join(tmpdir(), "runner-adopted-receipt-"));
  let authority: DurablePrpControlPlane | null = null;
  const server = createServer();
  server.on("upgrade", (request, socket, head) => {
    if (authority) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(listening => server.listen(0, "127.0.0.1", listening));
  const steps: string[] = [];
  let pid = 0, takenOverBy: DurablePrpControlPlane | null = null, suspended = false;
  const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root),
    stateDirectory: root, prpIdentity: { runnerInstanceId: "runner-taken-over", environmentLeaseId: "lease-taken-over",
      runId: "run-taken-over", normalizedSessionId: "session-taken-over", turnId: "turn-taken-over", itemId: "item-taken-over" },
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      authority = next;
      if (pid) {
        takenOverBy = next;
        // The suspension is durable here, and the Runner has not yet ended.
        next.onRunnerExitCommitted(() => { suspended = true; if (end === "that still lives") process.kill(pid, "SIGSTOP"); });
      }
      return { connectUrl: `ws://127.0.0.1:${(server.address() as AddressInfo).port}/runner`,
        release: async () => { if (authority === next) authority = null; },
        checkpoint: async (settlement: "settled" | "unsettled") => { steps.push(`saved ${settlement}`); } };
    },
  };
  const first = createCapabilityRunnerdCodexTransport(options);
  let adopted: ReturnType<typeof createCapabilityRunnerdCodexTransport> | null = null;
  try {
    const { thread } = await first.transport.request("thread/start", { cwd: tmpdir(), dynamicTools: [] }) as { thread: { id: string; sessionId: string } };
    const startedAt = first.transport.processInfo!().startedAt;
    await first.detachControllerForRestart();
    pid = first.evidence().runnerPid!;
    expect(alive()).toBe(true);
    adopted = createCapabilityRunnerdCodexTransport({ ...options, resumeDynamicTools: [],
      resumeProviderSession: { driverSessionId: thread.id, providerSessionId: thread.sessionId },
      runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
      adoptExistingRunner: { pid, processGroupId: pid, startedAt, signal: () => false, isAlive: () => {
        if (suspended && end === "that cannot be probed any more") throw new Error("fixture: probe unavailable");
        return alive();
      } },
      onCloseSettled: () => { steps.push("receipt"); }, onRunnerGone: () => { steps.push("gone"); } });
    await adopted.transport.request("thread/read", {});
    expect(takenOverBy).not.toBeNull();
    steps.length = 0;
    await adopted.transport.close();
    expect(suspended).toBe(true);
    expect(JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")).lifecycle).toBe("suspended");
    expect(steps).toEqual(takenOver[end] ? ["saved settled", "receipt"] : ["saved settled"]);
    if (end === "that still lives") expect(alive()).toBe(true);
  } finally {
    await adopted?.transport.close().catch(() => {});
    if (pid) { try { process.kill(pid, "SIGCONT"); process.kill(pid, "SIGKILL"); } catch { /* already gone */ } }
    server.closeAllConnections();
    await new Promise<void>(closed => server.close(() => closed()));
    await rm(root, { recursive: true, force: true });
  }
}, 60_000);
