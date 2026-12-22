// Fork: real PG, heartbeat, Pi RPC fixture, Runner and controller rotation. The external
// Runner's state directory is a second local tree, and the shell is local, not Boat.
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { readdir, rename } from "node:fs/promises";
import { join } from "node:path";
import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { archiveRemoteRunnerAuthorityState } from "./native-session-executor.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";
import { registerNativeRunnerCheckpoint, loadNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";

const digest = (data: Buffer) => createHash("sha256").update(data).digest("hex");
const state = (root: string) => join(root, "runner-state.json");
const epoch = (root: string, key: string) => join(root, "authority-epochs", `epoch-${key}`);

describeEmbeddedPostgres("Pi authority rotation with a retained Runner", () => {
  const rotations: Array<{ source: string; next: string; key: string; code: string }> = [];
  const task = piCrashFixture(async ({ root, execution, db }) => {
    const controller = join(root, execution.session.normalizedSessionId!);
    if (rotations.length === 0) {
      const path = join(controller, "control-plane", "control-plane-state.json");
      if (existsSync(path)) {
        const { identity } = JSON.parse(readFileSync(path, "utf8"));
        expect(await restoreNativeRunnerCheckpoint(db, { ...execution.binding, runId: identity.runId }, controller, identity.normalizedSessionId)).toBeTruthy();
      }
    }
    const box = join(root, "box"), runner = join(box, "runner");
    mkdirSync(runner, { recursive: true, mode: 0o700 });
    return {
      runnerStateDirectory: runner,
      controlPlaneRegistration: async authority => {
        await registerNativeRunnerCheckpoint({ db, binding: execution.binding, bootId: (await currentNativeControllerIdentity()).bootId, authority });
        return registerRunnerPrpAuthority({ companyId: execution.binding.companyId, runId: execution.binding.runId, authority });
      },
      readRunnerState: async () => JSON.parse(readFileSync(state(runner), "utf8")),
      archiveExternalRunnerState: async ({ archiveKey, priorIdentity }) => {
        const rotation = { source: priorIdentity.runId, next: execution.binding.runId, key: archiveKey, code: "ok" };
        rotations.push(rotation);
        try {
          return await archiveRemoteRunnerAuthorityState({ archiveKey, priorIdentity, remoteSessionRoot: box,
            remoteStateDirectory: runner, runner: { execute: async ({ command, args, timeoutMs }) => {
              const result = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
              if (result.error) throw result.error;
              return { exitCode: result.status, signal: result.signal, timedOut: false, stdout: result.stdout,
                stderr: result.stderr, pid: result.pid, startedAt: null };
            } } });
        } catch (error) {
          rotation.code = (error as Error).message;
          throw error;
        }
      },
    };
  });

  realProcessIt.each(["timeout", "second loss"] as const)("rotates from the last published authority after %s without losing either copy", async fault => {
    rotations.length = 0;
    const t = await task(fault === "timeout" ? "timeout" : "exit");
    const { first: a, crashed: b } = t;
    const box = join(t.root, "box"), controller = join(t.root, a.nativeSessionId!);
    expect(rotations).toMatchObject([{ source: a.id, next: b.id, code: "ok" }]);
    const archive = state(epoch(box, rotations[0]!.key));
    const committed = readFileSync(archive), live = readFileSync(state(join(box, "runner")));
    const previous = JSON.parse(committed.toString()), failed = JSON.parse(live.toString());
    const attempt = await readProviderAttemptOutcome(t.db, { runId: b.id, sinceSeq: 0 });
    console.log("epoch state", JSON.stringify({ rotations, attempt, copies: [previous, failed].map(row => ({ runId: row.runId,
      schema: row.schema, lifecycle: row.lifecycle, runner: row.runnerInstanceId, lease: row.environmentLeaseId,
      session: row.normalizedSessionId, seq: row.lastControllerCommandSeq,
      commands: Object.values(row.processedCommands).map((x: any) => [x.commandType,x.status,x.controllerSeq]) })) }));
    expect(previous).toMatchObject({ runId: a.id, lifecycle: "suspended" });
    expect(failed).toMatchObject({ runId: b.id, normalizedSessionId: a.nativeSessionId });
    expect(attempt).toBe("provider_not_started");
    // Simulate loss of the failed start's uncommitted controller projection. The retained
    // projection is the actual epoch A that the transport rotated before starting B.
    await rename(join(controller, "control-plane"), join(t.root, "failed-controller"));
    const binding = { companyId: t.companyId, issueId: t.issueId, runId: b.id };
    const journal = await loadNativeRunnerCheckpoint(t.db, binding);
    console.log("epoch journal", journal?.workCommandIds, [...(journal?.records.keys() ?? [])]);
    expect(await restoreNativeRunnerCheckpoint(t.db, { ...binding, runId: a.id }, controller, a.nativeSessionId!)).toBeTruthy();
    const runs = await t.recover(fault === "timeout" ? "ok" : "exit");
    const c = runs[2]!;
    console.log("epoch result", JSON.stringify({ rotations, status: c.status, code: c.errorCode, opens: await t.opens() }));
    expect(rotations.at(-1)).toMatchObject({ source: a.id, next: c.id, code: "ok" });
    expect(c).toMatchObject({ retryOfRunId: b.id, nativeSessionId: a.nativeSessionId });
    if (fault === "second loss") {
      expect(c).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      expect(await t.status()).toBe("blocked");
      expect(await t.recover("ok")).toHaveLength(3);
    } else expect(c.status).toBe("succeeded");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(digest(readFileSync(archive))).toBe(digest(committed));
    const copies = (await readdir(join(box, "authority-epochs"))).map(name => digest(readFileSync(state(join(box, "authority-epochs", name)))));
    expect(copies).toContain(digest(live));
  }, 150_000);
});
