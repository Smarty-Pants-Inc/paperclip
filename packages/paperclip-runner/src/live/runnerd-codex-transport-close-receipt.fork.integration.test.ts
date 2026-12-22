import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, expectTurnStarted, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

// The receipt of a close (onCloseSettled) lets another controller take the conversation up at once, so it may only be given
// when the Runner suspended and the settled checkpoint is saved. Real Runner, real PRP socket; the provider is a fixture.
const closes = {
  "after a completed turn": { provider: [], receipts: 1 },
  "after a failed turn": { provider: ["--fail-turn-immediately"], receipts: 1 },
  "after a checkpoint that was saved only the second time": { provider: [], receipts: 1 },
  "after a checkpoint that was never saved": { provider: [], receipts: 0 },
  "after the Runner was lost in its turn": { provider: ["--linger-after-turn-start"], receipts: 0 },
  "after a Runner that stopped answering, whose stop was refused": { provider: [], receipts: 0 },
} as const;
const refusedStop: keyof typeof closes = "after a Runner that stopped answering, whose stop was refused";

it.skipIf(process.platform === "win32").each(Object.keys(closes) as (keyof typeof closes)[])("gives a close its receipt only with a suspended Runner and a saved checkpoint: %s", async close => {
  const root = await mkdtemp(join(tmpdir(), "runner-close-receipt-"));
  const steps: string[] = [];
  let refusedSaves = close === "after a checkpoint that was saved only the second time" ? 1
    : close === "after a checkpoint that was never saved" ? Number.POSITIVE_INFINITY : 0;
  const bundle = createCapabilityRunnerdCodexTransport({
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root, ...closes[close].provider),
    stateDirectory: root, closeGraceMs: 1_000,
    controlPlaneRegistration: async authority => {
      await authority.start();
      return {
        release: async () => {},
        checkpoint: async settlement => {
          if (settlement === "settled" && refusedSaves-- > 0) { steps.push("save refused"); throw new Error("fixture: checkpoint storage unavailable"); }
          steps.push(`saved ${settlement}`);
        },
        ...(close === refusedStop ? { retireRunner: async () => false } : {}),
      };
    },
    onCloseSettled: () => { steps.push("receipt"); },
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
    const first = await transport.close().then(() => "closed", error => String(error));
    if (refusedSaves > 0 || close === "after a checkpoint that was saved only the second time") {
      expect(first).toContain("fixture: checkpoint storage unavailable");
      expect(receipts()).toBe(0);
      const second = await transport.close().then(() => "closed", error => String(error));
      if (refusedSaves > 0) expect(second).toContain("fixture: checkpoint storage unavailable");
      else expect(second).toBe("closed");
    } else expect(first).toBe("closed");
    expect(receipts()).toBe(closes[close].receipts);
    if (receipts()) expect(steps.indexOf("saved settled")).toBeLessThan(steps.indexOf("receipt"));
    else expect(steps).not.toContain("saved settled");
    // What a crash stop reports as well, and why it is no receipt.
    if (close === "after the Runner was lost in its turn") expect(steps).toContain("timings");
    if (close === refusedStop) expect(bundle.evidence().runnerExited).toBe(false);
  } finally {
    refusedSaves = 0;
    if (close === refusedStop && runnerPid) { process.kill(runnerPid, "SIGCONT"); process.kill(runnerPid, "SIGTERM"); }
    await transport.close().catch(() => {});
    await rm(root, { recursive: true, force: true });
  }
}, 45_000);
