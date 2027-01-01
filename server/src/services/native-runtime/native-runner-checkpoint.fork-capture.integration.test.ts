import { join } from "node:path";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { eq } from "drizzle-orm";
import { nativeRunFinalizations } from "@paperclipai/db";
import type { DurablePrpCheckpoint } from "@paperclipai/paperclip-runner";
import { expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { createRunnerdCodexTransport, DurablePrpControlPlane, readRunnerdArtifactBinding } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, nativeRunnerCheckpointWriter } from "./native-runner-checkpoint.js";

describeEmbeddedPostgres("incremental Runner checkpoints", () => {
  const environment = nativeRestartFixture();

  async function setup(label: string) {
    const { runtimeRoot, companyId, successor } = environment.current;
    const run = await environment.seedRun(label);
    const { db, runId, issueId } = run;
    const root = join(runtimeRoot, runId);
    const options = environment.transportOptions(run, root);
    const artifact = readRunnerdArtifactBinding(options.runnerBinary);
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: successor.bootId,
      generation: 1, leaseOwner: "checkpoint-controller" };
    await db.update(nativeRunFinalizations).set({ controllerBootId: owner.bootId, controllerPid: successor.pid,
      controllerProcessStartedAt: successor.processStartedAt, controllerGeneration: owner.generation,
      leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 900_000) })
      .where(eq(nativeRunFinalizations.runId, runId));
    const write = nativeRunnerCheckpointWriter(db, owner);
    const load = async () => {
      const saved = await loadNativeRunnerCheckpoint(db, owner);
      if (!saved) throw new Error("No durable checkpoint");
      return saved;
    };
    const plane = () => new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"),
      identity: options.prpIdentity, expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    return { root, options, write, load, plane };
  }

  realProcessIt("persists a credential prune made by a refused hello, which has no save of its own", async () => {
    const { root, options, write, load } = await setup("PRUNE");
    let authority!: DurablePrpControlPlane;
    let working!: DurablePrpControlPlane["store"];
    const bundle = createRunnerdCodexTransport({ ...options,
      controlPlaneRegistration: async core => {
        authority = core;
        working = core.store;
        core.setCheckpointPersistence(write);
        await core.start();
        return { connectUrl: core.connectUrl, release: () => core.stop() };
      },
      onSpawn: async () => {
        // Let the actual Runner's first hello arrive after its ticket expired.
        const [ticket] = Object.values(working.state.tickets);
        if (!ticket) throw new Error("No bootstrap ticket");
        vi.spyOn(Date, "now").mockReturnValue(ticket.expiresAtUnixMs + 1);
      },
    });
    const opening = bundle.transport.request("thread/start", { cwd: root }).catch(error => error);
    try {
      const ticketCount = (checkpoint: DurablePrpCheckpoint) =>
        Object.keys(JSON.parse(checkpoint.records.get("header")!).state.tickets).length;
      await vi.waitFor(() => expect(bundle.evidence().runnerPid).toBeTruthy(), { timeout: 10_000 });
      expect(ticketCount(await load())).toBe(1);
      await vi.waitFor(() => expect(Object.keys(working.state.tickets)).toHaveLength(0), { timeout: 5_000 });
      vi.restoreAllMocks();
      expect(authority.activeRunnerConnectionCount()).toBe(0);
      authority.queueCommand("session.snapshot", {}, "after-prune");
      await authority.flushCheckpoint();
      expect(ticketCount(await load())).toBe(0);
    } finally {
      vi.restoreAllMocks();
      await bundle.detachControllerForRestart();
      const pid = bundle.evidence().runnerPid;
      if (pid && !bundle.evidence().runnerExited) process.kill(pid, "SIGKILL");
      await opening;
    }
  }, 30_000);

  realProcessIt("rebuilds every checkpoint section after a capture fails partway", async () => {
    const { plane, options, write, load } = await setup("CAPTURE");
    const core = plane();
    const working = core.store;
    core.setCheckpointPersistence(write);
    try {
      core.queueCommand("session.snapshot", {}, "before-failure");
      await core.flushCheckpoint();
      core.persistPreparedLaunchConfiguration(options.prpIdentity, "pending-configuration");
      // Real serialization error in the dirty header. Repair only the bad field;
      // do not mark the header dirty again before the command-only save.
      const header = working.state;
      Object.assign(header, { malformedFrames: 1n });
      expect(() => core.flushCheckpoint()).toThrow(/BigInt/);
      header.malformedFrames = 1;
      core.queueCommand("session.snapshot", {}, "after-failure");
      await core.flushCheckpoint();
      const { records } = await load();
      expect(JSON.parse(records.get("header")!).state).toMatchObject({
        malformedFrames: 1, preparedLaunchConfigurations: [{ configurationId: "pending-configuration" }],
      });
      expect(JSON.parse(records.get("command:2")!).commandId).toBe("after-failure");
    } finally { await core.stop(); }
  });

  realProcessIt("drops the text once persisted, and a checkpoint read later still shows what it persisted", async () => {
    const { options, root, load, write } = await setup("LATE-READ");
    let authority!: DurablePrpControlPlane;
    let pending: { checkpoint: DurablePrpCheckpoint; key: string; text: string } | undefined;
    const bundle = createRunnerdCodexTransport({ ...options,
      controlPlaneRegistration: async core => {
        authority = core;
        core.setCheckpointPersistence(async checkpoint => {
          await write(checkpoint);
          for (const [key, text] of checkpoint.changedRecords) {
            if (key.startsWith("command:") && JSON.parse(text).commandId === "late-read" && !pending)
              pending = { checkpoint, key, text };
          }
        });
        await core.start();
        return { connectUrl: core.connectUrl, release: () => core.stop() };
      },
    });
    try {
      await bundle.transport.request("thread/start", { cwd: root, dynamicTools: [] });
      authority.queueCommand("session.snapshot", {}, "late-read", true);
      await vi.waitFor(() => expect(authority.commandOutcome("late-read")?.status).toBe("completed"), { timeout: 5_000 });
      await authority.flushCheckpoint();
      if (!pending) throw new Error("No queued command persisted");
      const { checkpoint, key, text } = pending;
      const command = JSON.parse(text);
      expect(JSON.parse((await load()).records.get(key)!)).toMatchObject({ commandId: command.commandId, status: "completed" });
      // Observe, without replacing the serializer: only a released string has
      // to be reconstructed from the fields of the original pending command.
      const stringify = vi.spyOn(JSON, "stringify");
      try {
        const late = checkpoint.records.get(key);
        const rebuilt = stringify.mock.calls.filter(([value]) => value?.commandId === command.commandId);
        expect(late).toBe(text);
        expect(rebuilt).toHaveLength(1);
      } finally { stringify.mockRestore(); }
    } finally { await bundle.transport.close(); }
  }, 30_000);

  realProcessIt("keeps the text of a version that a coalesced write superseded, and drops only what it persisted", async () => {
    const { plane, write, load } = await setup("COALESCE");
    const core = plane();
    const batches: string[][] = [];
    let signalStart!: () => void;
    const started = new Promise<void>(resolve => { signalStart = resolve; });
    core.setCheckpointPersistence(async checkpoint => {
      const ids = [...checkpoint.changedRecords].filter(([key]) => key.startsWith("command:"))
        .map(([, text]) => JSON.parse(text).commandId);
      batches.push(ids);
      const saving = write(checkpoint);
      if (ids.includes("in-flight")) signalStart();
      await saving;
    });
    try {
      for (let i = 0; i < 8; i++) core.queueCommand("session.snapshot", { i }, `base-${i}`);
      await core.flushCheckpoint();
      core.queueCommand("session.snapshot", {}, "in-flight");
      await started;
      // Observe the actual cache insertions while the preceding SQL write is
      // in flight. There is no record in the database for the withdrawn version.
      const inserts = vi.spyOn(WeakMap.prototype, "set");
      const entries = new Map<object, { key: string; json?: string }>();
      let suspend, snapshot;
      try {
        suspend = core.queueCommand("runner.suspend", {}, "withdrawn");
        expect(core.withdrawUndeliveredTerminalCommands()).toEqual(["runner.suspend"]);
        snapshot = core.queueCommand("session.snapshot", {}, "replacement");
        for (const [key, value] of inserts.mock.calls) {
          if (key === suspend || key === snapshot) entries.set(key, value as { key: string; json?: string });
        }
      } finally { inserts.mockRestore(); }
      expect(snapshot.controllerSeq).toBe(suspend.controllerSeq);
      const key = `command:${snapshot.controllerSeq}`;
      await core.flushCheckpoint();
      expect(batches.slice(1)).toEqual([["in-flight"], ["replacement"]]);
      expect(JSON.parse((await load()).records.get(key)!).commandId).toBe("replacement");
      expect(entries.get(snapshot)).toMatchObject({ key, json: undefined });
      expect(entries.get(suspend)?.key).toBe(key);
      expect(JSON.parse(entries.get(suspend)!.json!).type).toBe("runner.suspend");
    } finally { await core.stop(); }
  });

  realProcessIt("does not keep the command records that repeated whole-state clones replaced", async () => {
    const { plane, write, load } = await setup("CLONES");
    setFlagsFromString("--expose-gc");
    const gc = runInNewContext("gc") as () => void;
    const core = plane();
    const working = core.store;
    const commandChanges: number[] = [];
    core.setCheckpointPersistence(async checkpoint => {
      await write(checkpoint);
      commandChanges.push([...checkpoint.changedRecords.keys()].filter(k => k.startsWith("command:")).length);
    });
    try {
      const ticket = core.issueBootstrapTicket(60_000);
      for (let i = 0; i < 40; i++) core.queueCommand("session.snapshot", { index: i, payload: { text: "p".repeat(64) } }, `clone-${i}`);
      await core.flushCheckpoint();
      const commands = async () => [...(await load()).records].filter(([key]) => key.startsWith("command:")).sort();
      const initial = await commands();
      expect(initial).toHaveLength(40);
      const replaced: WeakRef<object>[] = [];
      for (let i = 0; i < 6; i++) {
        replaced.push(...working.state.commands.map(command => new WeakRef(command.payload)));
        // A relaunched build replaces the entire working state but no command.
        core.acceptRelaunchedRunner(ticket, { version: core.expectedRunner().version, digest: `sha256:${String(i).repeat(64)}` });
        await core.flushCheckpoint();
        expect(await commands()).toEqual(initial);
      }
      expect(commandChanges.slice(1)).toEqual([0, 0, 0, 0, 0, 0]);
      await new Promise<void>(resolve => setImmediate(resolve));
      gc();
      expect(replaced.filter(ref => ref.deref() !== undefined)).toHaveLength(0);
    } finally { await core.stop(); }
  }, 30_000);
});
