// Fork-only cases for dropping checkpoint record text once it is persisted (#22309 heap follow-up to #1753).
// Kept apart from the upstream-mirrored test files.
// - A record's text is never dropped for an unpersisted or failed checkpoint: the reset that follows a
//   failed write carries the text as it was captured, without rebuilding it.
// - After a successful write the text is dropped, and the checkpoint's records, read later, still show
//   the persisted text even though the command was since completed in place.
// - With records evicted from the window, every write set still adds up to a full capture.
// - A coalesced write drops the text of the versions it persisted only, not of versions it superseded.
// - Repeated whole-state clones do not keep the replaced command records alive.
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

import { afterEach, expect, it, vi } from "vitest";

import {
  DurablePrpControlPlane,
  durableRecoveryInternals,
  type DurablePrpCheckpoint,
  type DurablePrpControlPlaneStore,
} from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-fork-json-drop-1",
  environmentLeaseId: "environment-fork-json-drop-1",
  runId: "00000000-0000-4000-8000-000000000401",
  normalizedSessionId: "session-fork-json-drop-1",
  turnId: "turn-fork-json-drop-1",
  itemId: "item-fork-json-drop-1",
};
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

type Working = DurablePrpControlPlaneStore & { revision: number; commit(candidate: DurablePrpControlPlaneStore["state"], checkpointRequired?: boolean): void };
type CommittedEvent = DurablePrpControlPlaneStore["state"]["committedEvents"][number];

const roots: string[] = [];
afterEach(() => {
  vi.restoreAllMocks();
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

/** A control plane whose writes are applied as the server's checkpoint table applies them, and can be made to fail. */
function harness() {
  const root = mkdtempSync(resolve(tmpdir(), "runner-checkpoint-json-drop-"));
  roots.push(root);
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
  const working = core.store as Working;
  const saved = new Map<string, string>();
  const writes: DurablePrpCheckpoint[] = [];
  const control: { failNext: boolean; hold?: Promise<void> } = { failNext: false };
  core.setCheckpointPersistence(async checkpoint => {
    writes.push(checkpoint);
    if (control.hold !== undefined) {
      const hold = control.hold;
      control.hold = undefined;
      await hold;
    }
    if (control.failNext) {
      control.failNext = false;
      throw new Error("simulated_write_failure");
    }
    if (checkpoint.reset) saved.clear();
    for (const key of checkpoint.removedRecords) saved.delete(key);
    for (const [key, value] of checkpoint.changedRecords) saved.set(key, value);
  });
  let sourceSeq = 0;
  const commitEvent = (text: string, windowLimit = Number.POSITIVE_INFINITY): CommittedEvent => {
    sourceSeq += 1;
    const event = {
      sourceSeq, sourceEventId: `json-drop-${sourceSeq}`, eventType: "item.completed", priority: 0,
      envelope: { kind: "event", payload: { sourceSeq, eventType: "item.completed", text } },
      deliveryCount: 1, logicalEffectCount: 1,
    } as unknown as CommittedEvent;
    const state = working.state;
    const committedEvents = [...state.committedEvents, event];
    while (committedEvents.length > windowLimit) committedEvents.shift();
    working.commit({ ...state, committedEvents, ackedSourceSeq: sourceSeq }, true);
    return event;
  };
  return { core, working, saved, writes, control, commitEvent };
}

function fullCapture(state: DurablePrpControlPlaneStore["state"]): Map<string, string> {
  return new Map(durableRecoveryInternals.captureCheckpoint(state, expectedRunnerVersion, expectedRunnerDigest).records);
}

/** Counts the rebuilds of a dropped record's text: JSON.stringify of a null-prototype copy of the record. */
function countRebuilds(matches: (value: Record<string, unknown>) => boolean): { count: number } {
  const counter = { count: 0 };
  const stringify = JSON.stringify;
  vi.spyOn(JSON, "stringify").mockImplementation(((value: unknown, ...rest: unknown[]) => {
    if (typeof value === "object" && value !== null && Object.getPrototypeOf(value) === null
      && matches(value as Record<string, unknown>)) counter.count += 1;
    return stringify(value, ...(rest as []));
  }) as typeof JSON.stringify);
  return counter;
}

it("never drops a record's text for a failed checkpoint: the next reset carries the text as captured", async () => {
  const { core, saved, writes, control, commitEvent } = harness();
  try {
    commitEvent("baseline");
    await core.flushCheckpoint();

    const event = commitEvent("as-captured");
    control.failNext = true;
    await expect(core.flushCheckpoint()).rejects.toThrow("simulated_write_failure");
    expect(writes.at(-1)!.changedRecords.get(`event:${event.sourceSeq}`)).toContain("as-captured");

    // Probe only: an in-place edit below the top level is invisible to the record cache. Had the failed
    // write dropped the captured text, the reset below would rebuild it and carry "edited-later".
    (event as unknown as { envelope: { payload: { text: string } } }).envelope.payload.text = "edited-later";
    const rebuilds = countRebuilds(value => value.sourceSeq === event.sourceSeq);
    commitEvent("after-failure");
    await core.flushCheckpoint();

    const retry = writes.at(-1)!;
    expect(retry.reset).toBe(true);
    expect(rebuilds.count).toBe(0);
    expect(retry.changedRecords.get(`event:${event.sourceSeq}`)).toContain("as-captured");
    expect(saved.get(`event:${event.sourceSeq}`)).toContain("as-captured");
    expect(saved.get(`event:${event.sourceSeq}`)).not.toContain("edited-later");
  } finally {
    await core.stop();
  }
});

it("drops the text once persisted, and a checkpoint read later still shows what it persisted", async () => {
  const { core, working, saved, writes, commitEvent } = harness();
  try {
    commitEvent("baseline");
    await core.flushCheckpoint();
    core.queueCommand("session.snapshot", {}, "json-drop-command");
    await core.flushCheckpoint();
    const queued = writes.at(-1)!;
    const command = working.state.commands.find(candidate => candidate.commandId === "json-drop-command")!;
    const key = `command:${command.controllerSeq}`;
    const persistedText = queued.changedRecords.get(key)!;
    expect(JSON.parse(persistedText).status).toBe("pending");

    // Complete the command in place, as the controller does, and persist that too.
    (command as { status: string }).status = "completed";
    working.commit(working.state);
    await core.flushCheckpoint();
    expect(JSON.parse(writes.at(-1)!.changedRecords.get(key)!).status).toBe("completed");
    expect(saved).toEqual(fullCapture(working.state));

    // The persisted write no longer holds the pending text, so reading it now rebuilds the text from the
    // fields captured with it: the same bytes, not the completed command.
    const rebuilds = countRebuilds(value => value.commandId === "json-drop-command");
    expect(queued.records.get(key)).toBe(persistedText);
    expect(rebuilds.count).toBe(1);
  } finally {
    await core.stop();
  }
});

type RecordEntry = { key: string; json: string | undefined; fields: readonly unknown[] };

/** Collects the record cache's entries as they are created, keyed by the state object each describes. */
function collectEntries(): Map<WeakKey, RecordEntry[]> {
  const entries = new Map<WeakKey, RecordEntry[]>();
  const set = WeakMap.prototype.set;
  vi.spyOn(WeakMap.prototype, "set").mockImplementation(function (this: WeakMap<WeakKey, unknown>, key: WeakKey, value: unknown) {
    const entry = value as RecordEntry;
    if (typeof entry === "object" && entry !== null && typeof entry.key === "string" && Array.isArray(entry.fields) && "json" in entry) {
      entries.set(key, [...entries.get(key) ?? [], entry]);
    }
    return set.call(this, key, value);
  });
  return entries;
}

it("keeps the text of a version that a coalesced write superseded, and drops only what it persisted", async () => {
  const { core, working, saved, writes, control, commitEvent } = harness();
  try {
    commitEvent("baseline");
    // Enough other commands that replacing one key is logged as a patch, not a section rebuild.
    for (let index = 0; index < 8; index += 1) core.queueCommand("session.snapshot", { index }, `json-drop-other-${index}`);
    await core.flushCheckpoint();
    const entries = collectEntries();

    // Hold the next write open, so the captures below coalesce into one waiting write behind it.
    let release!: () => void;
    control.hold = new Promise<void>(done => { release = done; });
    const event = commitEvent("in-flight");
    const inFlight = core.flushCheckpoint();
    for (let tick = 0; tick < 20 && control.hold !== undefined; tick += 1) await new Promise(done => setImmediate(done));
    expect(control.hold).toBeUndefined();
    const started = writes.length;

    // runner.suspend, withdrawn before the waiting write starts, then session.snapshot on the same sequence key.
    const suspend = core.queueCommand("runner.suspend", {}, "json-drop-suspend");
    expect(core.withdrawUndeliveredTerminalCommands()).toEqual(["runner.suspend"]);
    const snapshot = core.queueCommand("session.snapshot", {}, "json-drop-snapshot");
    expect(snapshot.controllerSeq).toBe(suspend.controllerSeq);
    const key = `command:${snapshot.controllerSeq}`;
    expect(writes.length).toBe(started);

    release();
    await inFlight;
    await core.flushCheckpoint();
    expect(writes.length).toBe(started + 1);
    const coalesced = writes.at(-1)!;
    expect(JSON.parse(coalesced.changedRecords.get(key)!).type).toBe("session.snapshot");
    expect(saved).toEqual(fullCapture(working.state));
    expect(saved.get(`event:${event.sourceSeq}`)).toContain("in-flight");

    const suspendEntry = entries.get(suspend)!.at(-1)!;
    const snapshotEntry = entries.get(snapshot)!.at(-1)!;
    expect(suspendEntry.key).toBe(key);
    expect(snapshotEntry.json).toBeUndefined();
    // runner.suspend was never persisted, so the write that superseded it must not drop its text.
    expect(suspendEntry.json).toBeDefined();
    expect(JSON.parse(suspendEntry.json!).type).toBe("runner.suspend");
  } finally {
    await core.stop();
  }
});

it("does not keep the command records that repeated whole-state clones replaced", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const { core, working, saved, writes, commitEvent } = harness();
  try {
    commitEvent("baseline");
    for (let index = 0; index < 40; index += 1) core.queueCommand("session.snapshot", { index, payload: { text: "p".repeat(64) } }, `json-drop-clone-${index}`);
    await core.flushCheckpoint();
    // Each checkpoint keeps its own snapshot for a late `records` read, so the test keeps none of them.
    writes.splice(0);

    const replaced: WeakRef<object>[] = [];
    for (let round = 0; round < 6; round += 1) {
      // An entry keeps a record's top-level values, so watch the nested payload each replaced command held.
      replaced.push(...working.state.commands.map(command => new WeakRef(command.payload as object)));
      working.commit(structuredClone(working.state));
      await core.flushCheckpoint();
      expect(writes.map(write => write.changedRecords.size)).toEqual([0]);
      writes.splice(0);
      expect(saved).toEqual(fullCapture(working.state));
    }

    for (let pass = 0; pass < 4; pass += 1) {
      await new Promise(done => setImmediate(done));
      gc();
    }
    // Every replaced generation is gone: no patch log keeps the replaced entries, or the values they hold.
    expect(replaced.filter(ref => ref.deref() !== undefined).length).toBe(0);
  } finally {
    await core.stop();
  }
});

it("keeps every write set equal to a full capture while the window evicts records", async () => {
  const { core, working, saved, commitEvent } = harness();
  try {
    for (let index = 0; index < 200; index += 1) {
      commitEvent(`window-${index}`, 40);
      if (index % 7 === 3) core.queueCommand("session.snapshot", { index }, `json-drop-window-${index}`);
      await core.flushCheckpoint();
      expect(saved).toEqual(fullCapture(working.state));
    }
  } finally {
    await core.stop();
  }
});
