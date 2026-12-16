// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream restart-recovery suite so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { resolve } from "node:path";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { readProcessStartedAt } from "../hot-restart.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { claimNativeRestartRecoveries } from "./native-restart-recovery.js";
import { nativeRestartFixture, describeEmbeddedPostgres, processAlive, waitForCondition, stopOwnedProcessGroup } from "../../__tests__/helpers/native-restart.js";

/**
 * The controller-restart lane resumes or reattaches the SAME run. A run a person stopped is the person's move: a restart must not resume it, give it
 * another provider attempt, or bump its controller generation. Real Postgres, the real claim, no stand-ins.
 */
describeEmbeddedPostgres("native restart recovery and a person's Stop", () => {
  const environment = nativeRestartFixture();
  const { seedRun } = environment;
  let runtimeRoot: typeof environment.current.runtimeRoot;
  let companyId: typeof environment.current.companyId;
  let agentId: typeof environment.current.agentId;
  let successor: typeof environment.current.successor;
  beforeAll(() => { ({ runtimeRoot, companyId, agentId, successor } = environment.current); });

  const stops = {
    "a confirmed turn-only Stop": { personStop: { requestedAt: new Date().toISOString() } },
    "a held Stop": { personStopHeld: { requestedAt: new Date().toISOString() } },
    "a person's cancel of the run": { cancelledByActorType: "user", cancelledByUserId: "operator" },
  } as const;

  /** A run whose controller died holding its lease and whose provider session is saved: the shape the restart lane resumes. */
  async function deadControllerRun(label: string, status: "running" | "failed", resultJson?: Record<string, unknown>) {
    const fixture = await seedRun(label);
    await fixture.db.update(heartbeatRuns).set({
      status,
      ...(status === "failed" ? { finishedAt: new Date(), errorCode: "native_session_interrupted" } : {}),
      ...(resultJson ? { resultJson } : {}),
      runnerProfileJson: { sessionCheckpoint: { sessionId: fixture.native.normalizedSessionId,
        identity: { companyId, issueId: fixture.issueId, runId: fixture.runId, agentId, sessionId: fixture.native.normalizedSessionId },
        providerSessionId: `provider-${label}`, providerIdentity: { kind: "codex", providerSessionId: `provider-${label}` } } },
    }).where(eq(heartbeatRuns.id, fixture.runId));
    await fixture.db.update(nativeRunFinalizations).set({
      leaseOwner: "dead-controller", leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: "dead-controller-boot", controllerHostHash: (await currentControllerProcess()).hostHash,
      controllerPid: 2_000_000_002, controllerProcessStartedAt: new Date("2026-09-04T10:00:00.000Z"), controllerGeneration: 4,
    }).where(eq(nativeRunFinalizations.runId, fixture.runId));
    return fixture;
  }
  const claim = (fixture: { db: Parameters<typeof claimNativeRestartRecoveries>[0]["db"]; runId: string }) =>
    claimNativeRestartRecoveries({ db: fixture.db, controller: successor, restartKind: "hard", now: new Date(), runIds: [fixture.runId] });
  const attempt = async (fixture: { db: Parameters<typeof claimNativeRestartRecoveries>[0]["db"]; runId: string }) =>
    (await fixture.db.select({ generation: nativeRunFinalizations.controllerGeneration, attempt: nativeRunFinalizations.attempt })
      .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fixture.runId)))[0]!;

  it.each(["running", "failed"] as const)("control: a %s run nobody stopped, whose controller died, is resumed", async status => {
    const fixture = await deadControllerRun(`CTRL-${status}-${randomUUID()}`, status);
    const dispositions = await claim(fixture);
    expect(dispositions.map(entry => entry.kind)).toContain("resume_dead_runner");
  });

  for (const status of ["running", "failed"] as const) {
    it.each(Object.entries(stops))(`a %s ${status} run whose controller died is NOT resumed, and gets no new attempt`, async (_name, resultJson) => {
      const fixture = await deadControllerRun(`STOP-${status}-${randomUUID()}`, status, resultJson as Record<string, unknown>);
      const before = await attempt(fixture);
      const dispositions = await claim(fixture);
      expect(dispositions.map(entry => entry.kind)).not.toContain("resume_dead_runner");
      expect(dispositions.map(entry => entry.kind)).not.toContain("reattach_existing_runner");
      expect(dispositions.map(entry => entry.kind)).not.toContain("reattach_remote_runner");
      expect(await attempt(fixture)).toEqual(before);
    });
  }

  // A surviving runner: its live process still matches the saved identity, so the lane reattaches to it. That supervises the run to its end (the Stop's
  // own finalization) and starts no turn, so it is allowed; what a Stop forbids is another provider attempt.
  it("a stopped run whose runner survived is reattached for its end only: no new provider attempt", async () => {
    for (const [label, resultJson] of [["control", undefined], ["stopped", stops["a confirmed turn-only Stop"] as Record<string, unknown>]] as const) {
      const fixture = await seedRun(`ALIVE-${label}-${randomUUID()}`);
      const stateDirectory = resolve(runtimeRoot, fixture.runId);
      const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", stateDirectory],
        { detached: process.platform !== "win32", stdio: "ignore" });
      child.unref();
      const pid = child.pid ?? null;
      if (!pid) throw new Error("Failed to launch the runner stand-in");
      try {
        await waitForCondition("runner stand-in startup", () => processAlive(pid));
        const startedAt = await readProcessStartedAt(pid);
        if (!startedAt) throw new Error("Runner stand-in fingerprint unavailable");
        await fixture.db.update(heartbeatRuns).set({ processPid: pid, processGroupId: process.platform === "win32" ? null : pid,
          processStartedAt: new Date(startedAt), ...(resultJson ? { resultJson } : {}) }).where(eq(heartbeatRuns.id, fixture.runId));
        const before = await attempt(fixture);
        const kinds = (await claim(fixture)).map(entry => entry.kind);
        expect(kinds).toEqual(["reattach_existing_runner"]);
        expect((await attempt(fixture)).attempt).toBe(before.attempt);
      } finally { await stopOwnedProcessGroup(pid, stateDirectory).catch(() => undefined); }
    }
  });
});
