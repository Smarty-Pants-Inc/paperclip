// Fork: real PG, heartbeat, Pi RPC fixture, Runner and controller rotation. The external
// Runner's state directory is a second local tree, and the command host is local, not Boat.
import { createHash, randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { link, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { agents, companies, heartbeatRunEvents, nativeRunnerCheckpoints } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { archiveRemoteRunnerAuthorityState, REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT } from "./native-session-executor.js";
import { readProviderAttemptOutcome } from "./provider-attempt-outcome.js";
import { encryptNativeRunnerCheckpointParts, registerNativeRunnerCheckpoint, loadNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";

const digest = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const state = (root: string) => join(root, "runner-state.json");
const epoch = (root: string, key: string) => join(root, "authority-epochs", `epoch-${key}`);
const localHost: Pick<CommandManagedRuntimeRunner, "execute"> = {
  async execute({ command, args, timeoutMs }) {
    const result = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
    if (result.error) throw result.error;
    return { exitCode: result.status, signal: result.signal, timedOut: false, stdout: result.stdout,
      stderr: result.stderr, pid: result.pid, startedAt: null };
  },
};

// Run the stock (also 15.2) reader between archiving B and the next spawn.
function readAfterMove(box: string, key: string) {
  const dir = epoch(box, key);
  const result = spawnSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT, "paperclip-runner-authority-archive",
    state(join(box, "runner")), dir, state(dir)], { encoding: "utf8", timeout: 10_000 });
  if (result.status !== 0) throw new Error("stock reader refused the archived epoch");
  return Buffer.from(result.stdout, "base64");
}

describe("which run's state may take an archive's place", () => {
  it.each([
    ["the run being put aside, alone", { runId: "good" }, true],
    ["the run being put aside, with an earlier run in a report", { outbox: [{ payload: { runId: "earlier" } }], runId: "good" }, true],
    ["another run", { runId: "later" }, false],
    ["another run that still names the one being put aside", { outbox: [{ payload: { runId: "good" } }], runId: "later" }, false],
    ["no run of its own", { outbox: [{ payload: { runId: "good" } }, { payload: { runId: "earlier" } }] }, false],
  ] as const)("%s", async (_what, live, moves) => {
    const root = await mkdtemp(join(tmpdir(), "pc-put-aside-")), dir = epoch(root, "a");
    try {
      const text = JSON.stringify({ schema: "paperclip.runner.durable.state.v1", ...live });
      await writeFile(state(root), text);
      const result = spawnSync("sh", ["-c", REMOTE_RUNNER_AUTHORITY_ARCHIVE_SCRIPT, "paperclip-runner-authority-archive", state(root), dir, state(dir), "good"],
        { encoding: "utf8", timeout: 10_000 });
      expect(result.status).toBe(moves ? 0 : 1);
      expect(moves ? Buffer.from(result.stdout, "base64").toString() : result.stdout).toBe(moves ? text : "runner_archive_out_of_sight");
      expect([existsSync(state(root)), existsSync(state(dir))]).toEqual([!moves, moves]);
    } finally { await rm(root, { recursive: true, force: true }); }
  });
});

describeEmbeddedPostgres("Pi authority rotation with a retained Runner", () => {
  const rotations: Array<{ source: string; next: string; key: string; code: string }> = [];
  let afterMove: Buffer | undefined;
  let loseMoveReply = false;
  let replaceDuringVerification = false;
  let otherCompanyEvent: (() => Promise<void>) | undefined;
  const task = piCrashFixture(async ({ root, execution, db }) => {
    const controller = join(root, execution.session.normalizedSessionId!);
    const path = join(controller, "control-plane", "control-plane-state.json");
    if (!rotations.length && existsSync(path)) {
      const { identity } = JSON.parse(readFileSync(path, "utf8"));
      expect(await restoreNativeRunnerCheckpoint(db, { ...execution.binding, runId: identity.runId }, controller, identity.normalizedSessionId)).toBeTruthy();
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
          const archived = await archiveRemoteRunnerAuthorityState({ archiveKey, priorIdentity, current: { db, execution },
            remoteSessionRoot: box, remoteStateDirectory: runner, runner: {
              async execute(input) {
                if (input.command === "node" && otherCompanyEvent) {
                  await otherCompanyEvent();
                  otherCompanyEvent = undefined;
                }
                // Force a competing publish after the real read of B's linked file.
                // Both the link and rename happen on the test box's filesystem.
                if (replaceDuringVerification && input.command === "node") {
                  const timing = `{
                    const fs = require('node:fs'), read = fs.readFileSync;
                    fs.readFileSync = function (file, ...args) {
                      const bytes = read.call(this, file, ...args);
                      if (file === process.argv[5]) {
                        fs.readFileSync = read;
                        fs.renameSync(process.argv[1] + '.incoming', process.argv[1]);
                      }
                      return bytes;
                    };
                  }`;
                  input = { ...input, args: ["-e", timing + input.args![1], ...input.args!.slice(2)] };
                }
                const result = await localHost.execute(input);
                // Lose only the acknowledgement, after the command has really moved B.
                return loseMoveReply && result.stdout.startsWith("archived:") ? { ...result, stdout: "" } : result;
              },
            } });
          if (rotations.length === 2) afterMove = readAfterMove(box, archiveKey);
          return archived;
        } catch (error) {
          rotation.code = (error as Error).message;
          throw error;
        }
      },
    };
  });

  realProcessIt.each(["timeout", "second loss", "linked before interruption", "lost move reply", "foreign destination",
    "foreign live", "wrong lease", "accepted turn", "lost pointer", "same run mismatch",
    "replaced during verification", "other company accepted", "fourth pending drain"] as const)(
    "rotates from the last published authority only for the proven failed start: %s", async fault => {
    rotations.length = 0;
    afterMove = undefined;
    loseMoveReply = fault === "lost move reply";
    replaceDuringVerification = fault === "replaced during verification";
    otherCompanyEvent = undefined;
    const t = await task(fault === "timeout" ? "timeout" : "exit");
    const { first: a, crashed: b } = t;
    const box = join(t.root, "box"), controller = join(t.root, a.nativeSessionId!);
    expect(rotations).toMatchObject([{ source: a.id, next: b.id, code: "ok" }]);
    const archive = state(epoch(box, rotations[0]!.key)), livePath = state(join(box, "runner"));
    const committed = readFileSync(archive), live = readFileSync(livePath);
    const previous = JSON.parse(committed.toString()), failed = JSON.parse(live.toString());
    const attempt = await readProviderAttemptOutcome(t.db, { runId: b.id, sinceSeq: 0 });
    expect(previous).toMatchObject({ runId: a.id, lifecycle: "suspended" });
    expect(failed).toMatchObject({ runId: b.id, normalizedSessionId: a.nativeSessionId, runnerInstanceId: previous.runnerInstanceId,
      environmentLeaseId: previous.environmentLeaseId, lifecycle: "suspended", lastControllerCommandSeq: 3 });
    expect(attempt).toBe("provider_not_started");
    // Simulate losing B's local controller projection (not its durable journal). Restore
    // the last published authority A from its actual PG checkpoint on the same session.
    await rename(join(controller, "control-plane"), join(t.root, "failed-controller"));
    const binding = { companyId: t.companyId, issueId: t.issueId, runId: b.id };
    const journal = await loadNativeRunnerCheckpoint(t.db, binding);
    const identity = inspectDurablePrpCheckpointHeader(journal!.records.get("header")!);
    expect(identity?.runId).toBe(b.id);
    const bEpoch = epoch(box, digest(JSON.stringify(identity)).slice(0, 24));
    expect(await restoreNativeRunnerCheckpoint(t.db, { ...binding, runId: a.id }, controller, a.nativeSessionId!)).toBeTruthy();
    if (fault === "fourth pending drain") {
      // B's controller recorded another drain, but the suspended Runner never received it.
      const drain = { ...JSON.parse(journal!.records.get("command:2")!), controllerSeq: 4,
        commandId: "pending-drain", status: "pending", result: null };
      const cursor = { ...JSON.parse(journal!.records.get("cursor")!), commandCount: 4 };
      const parts = await encryptNativeRunnerCheckpointParts(binding, new Map([
        ["command:4", JSON.stringify(drain)], ["cursor", JSON.stringify(cursor)],
      ]));
      await t.db.transaction(async tx => {
        await tx.insert(nativeRunnerCheckpoints).values(parts.find(p => p.part === "command:4")!);
        await tx.update(nativeRunnerCheckpoints).set({ material: parts.find(p => p.part === "cursor")!.material })
          .where(and(eq(nativeRunnerCheckpoints.companyId, binding.companyId), eq(nativeRunnerCheckpoints.issueId, binding.issueId),
            eq(nativeRunnerCheckpoints.runId, binding.runId), eq(nativeRunnerCheckpoints.part, "cursor")));
      });
      const saved = await loadNativeRunnerCheckpoint(t.db, binding);
      expect(JSON.parse(saved!.records.get("command:4")!)).toMatchObject({ type: "runner.drain", status: "pending" });
      expect(saved!.workCommandIds).toEqual(journal!.workCommandIds);
    }
    if (fault === "linked before interruption" || fault === "foreign destination") {
      await mkdir(bEpoch, { mode: 0o700 });
      if (fault === "linked before interruption") await link(livePath, state(bEpoch));
      else await writeFile(state(bEpoch), "different", { flag: "wx" });
    }
    if (fault === "foreign live") await writeFile(livePath, JSON.stringify({ ...failed, runId: randomUUID() }));
    if (fault === "wrong lease") await writeFile(livePath, JSON.stringify({ ...failed, environmentLeaseId: randomUUID() }));
    if (fault === "lost pointer") t.edits.duringSetup = async () => {
      delete t.edits.duringSetup;
      expect((await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId }))?.clearedTaskSessions).toBe(1);
    };
    if (fault === "accepted turn") await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, agentId: t.agentId, runId: b.id,
      eventType: "turn.accepted", stream: "system", level: "info" });
    if (fault === "same run mismatch") await writeFile(livePath, JSON.stringify({ ...previous,
      lastControllerCommandSeq: previous.lastControllerCommandSeq + 1 }));
    const incoming = JSON.stringify({ ...failed, runId: randomUUID() });
    if (replaceDuringVerification) await writeFile(livePath + ".incoming", incoming, { flag: "wx" });
    if (fault === "other company accepted") otherCompanyEvent = async () => {
      // A foreign event can share the run key via the independent event FKs.
      const companyId = randomUUID(), agentId = randomUUID();
      await t.db.insert(companies).values({ id: companyId, name: "Other", issuePrefix: "ALT" });
      await t.db.insert(agents).values({ id: agentId, companyId, name: "Other worker", role: "engineer" });
      await t.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: b.id, seq: 1_000_000, eventType: "turn.accepted" });
    };
    const before = readFileSync(livePath);
    const runs = await t.recover(fault === "second loss" ? "exit" : "ok");
    const c = runs[2]!;
    expect(digest(readFileSync(archive))).toBe(digest(committed));
    if (fault === "lost move reply") {
      expect(c).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(existsSync(livePath)).toBe(false);
      expect(readAfterMove(box, rotations[0]!.key)).toEqual(committed);
      expect(readFileSync(state(bEpoch))).toEqual(live);
      return;
    }
    if (fault === "lost pointer") {
      expect(rotations).toHaveLength(1);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(readFileSync(livePath)).toEqual(before);
      expect(existsSync(state(bEpoch))).toBe(false);
      return;
    }
    if (fault === "foreign destination" || fault === "foreign live" || fault === "wrong lease" || fault === "accepted turn" ||
        fault === "same run mismatch" || fault === "replaced during verification" || fault === "fourth pending drain") {
      if (replaceDuringVerification) {
        expect(existsSync(livePath + ".incoming")).toBe(false);
        expect(digest(readFileSync(livePath))).toBe(digest(incoming));
        expect(digest(readFileSync(state(bEpoch)))).toBe(digest(live));
      } else {
        expect(digest(readFileSync(livePath))).toBe(digest(before));
        if (fault === "foreign destination") expect(readFileSync(state(bEpoch), "utf8")).toBe("different");
        else expect(existsSync(state(bEpoch))).toBe(false);
      }
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect(rotations.at(-1)?.code).toBe("runner_remote_authority_archive_failed");
      expect(c).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" });
      return;
    }
    expect(otherCompanyEvent).toBeUndefined();
    expect(rotations.at(-1)).toMatchObject({ source: a.id, next: c.id, key: rotations[0]!.key, code: "ok" });
    expect(afterMove).toEqual(committed);
    expect(readFileSync(state(bEpoch))).toEqual(live);
    expect(c).toMatchObject({ retryOfRunId: b.id, nativeSessionId: a.nativeSessionId });
    if (fault === "second loss") {
      expect(c).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      expect(await t.status()).toBe("blocked");
      expect(await t.recover("ok")).toHaveLength(3);
    } else expect(c.status).toBe("succeeded");
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 150_000);
});
