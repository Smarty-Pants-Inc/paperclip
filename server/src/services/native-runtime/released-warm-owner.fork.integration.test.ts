import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { registerPluginRunnerReleaseResumeSuite } from "../../__tests__/helpers/plugin-runner-release-resume.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { warmOwnerHandoverHint, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { warmSessionOwnerClosed } from "./native-restart-recovery.js";

// Use a different process to read the real holder's identity. In the owner
// process the wait reader correctly returns null even before hand-over.
const reader = `
  const { liveWarmSessionOwnerRetryAt } = await import(process.argv[1]);
  const { owner, finishedAt, idleTimeoutMs, bound } = JSON.parse(process.argv[2]);
  owner.updatedAt = new Date(owner.updatedAt);
  if (owner.controllerProcessStartedAt) owner.controllerProcessStartedAt = new Date(owner.controllerProcessStartedAt);
  const waiting = async offset => Boolean(await liveWarmSessionOwnerRetryAt({ owner,
    finishedAt: new Date(finishedAt), idleTimeoutMs, now: new Date(Date.now() + offset) }));
  console.log(JSON.stringify([await waiting(0), await waiting(bound)]));
`;
const idleTimeoutMs = 15 * 60_000;

registerPluginRunnerReleaseResumeSuite("adopted", {
  label: "hands a released %s Runner over for an %s turn without waiting for the owner's timeout",
  idleTimeoutMs,
  async afterRelease({ db, companyId, runId }) {
    const read = async () => {
      const [row] = await db.select({
        controllerBootId: nativeRunFinalizations.controllerBootId,
        controllerPid: nativeRunFinalizations.controllerPid,
        controllerHostHash: nativeRunFinalizations.controllerHostHash,
        controllerProcessStartedAt: nativeRunFinalizations.controllerProcessStartedAt,
        updatedAt: nativeRunFinalizations.updatedAt,
        failureDetail: sql`jsonb_build_object('warmSessionClosed', ${nativeRunFinalizations.failureDetail}->'warmSessionClosed')`,
      }).from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
        eq(nativeRunFinalizations.runId, runId)));
      return row!;
    };
    const [run] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const waiting = async () => {
      const owner = await read();
      const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx", "--input-type=module", "-e", reader,
        new URL("./native-restart-recovery.ts", import.meta.url).href,
        JSON.stringify({ owner, finishedAt: run!.finishedAt, idleTimeoutMs, bound: WARM_OWNER_HANDOVER_TIMEOUT_MS })],
      { cwd: new URL("../../../", import.meta.url), timeout: 25_000 });
      return JSON.parse(stdout.trim().split("\n").at(-1)!);
    };
    const owner = await read();
    expect(run!.finishedAt).not.toBeNull();
    expect(warmSessionOwnerClosed(owner)).toBe(false);
    expect(await waiting()).toEqual([true, true]);
    await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
      warmOwnerHandoverHint({ companyId, runId, controllerBootId: owner.controllerBootId! })));
    await vi.waitFor(async () => expect(warmSessionOwnerClosed(await read())).toBe(true), { timeout: 10_000 });
    expect(await waiting()).toEqual([false, false]);
    // The existing fixture then checks adoption and a further cached turn:
    // same Runner PID and provider thread, one launch and three accepted turns.
  },
});
