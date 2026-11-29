import { mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it, expect, vi } from "vitest";

// No database service or key material: only the IO boundary is in memory.
// The production writer, removal branch, loader, decoder and restore all run.
vi.mock("@paperclipai/db", async original => ({ ...await original<object>(), checkpointDb: (db: unknown) => db }));
vi.mock("../../secrets/local-encrypted-provider.js", () => ({
  createLocalEncryptedCipher: () => ({ encrypt: (text: string) => ({ fixture: text }), decrypt: (material: { fixture: string }) => material.fixture }),
  deriveLocalEncryptedInstanceSecret: () => "not-used-in-this-fixture",
}));
vi.mock("../live-run-recovery-notifications.js", () => ({ notifyLiveRunRecovery: async () => {} }));
import { nativeRunnerCheckpointWriter, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { runnerdStateHasNoProviderTurn, runnerdStateIsIncompleteBootstrap } from "./native-bootstrap-proof.js";
import { DurablePrpControlPlane, durableRecoveryInternals } from "../../../../packages/paperclip-runner/src/control-plane/durable-prp-control-plane.js";
import { environmentLeases, issues } from "@paperclipai/db";

// A retained work-id delta is not a whole-history no-new-work proof after compaction.
it("does not let an expired checkpoint owner hide new work by compacting its only work commands", async () => {
  const root = mkdtempSync(join(tmpdir(), "compacted-expired-checkpoint-owner-"));
  const identity = { runId: "expired-run", runnerInstanceId: "expired-runner", environmentLeaseId: "expired-lease",
    normalizedSessionId: "expired-session", turnId: "expired-turn", itemId: "expired-item" };
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity,
    expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
  try {
    for (let i = 1; i <= 500; i++) {
      const payload = { callId: `work-${i}`, operationId: "get_task_context", correlation: {
        runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId } };
      const command = core.queueCommand(i > 400 && i < 500 ? "semantic_tool.result" : "session.snapshot", payload);
      if (i < 500) {
        command.status = "completed";
        command.result = { commandId: command.commandId, commandType: command.type, controllerSeq: i, status: "completed", result: {} };
        core.store.state.commandDeliveryCounts[command.commandId] = 1;
      }
      if (command.type === "semantic_tool.result") {
        const sourceSeq = i - 400, sourceEventId = `work-result-${i}`;
        core.store.state.committedEvents.push({ sourceSeq, sourceEventId, eventType: "semantic_tool.result", priority: 0,
          envelope: { payload: { payload: { semantic_tool: { ...payload, phase: "result" } } } }, deliveryCount: 1, logicalEffectCount: 1 });
        core.store.state.ackedSourceSeq = sourceSeq;
      }
    }
    core.store.state.committedEvents.push({ sourceSeq: 100, sourceEventId: "work-turn-closed", eventType: "turn.completed", priority: 0,
      envelope: { payload: { ...identity, eventType: "turn.completed", payload: {} } }, deliveryCount: 1, logicalEffectCount: 1 });
    core.store.state.ackedSourceSeq = 100;
    const before = durableRecoveryInternals.captureCheckpoint(core.store.state, "0.3.0", `sha256:${"a".repeat(64)}`);
    expect(before.workCommandIds).toHaveLength(99);
    core.queueCommand("session.snapshot");
    expect(core.store.state.compactedCommandCount).toBe(99);
    const after = durableRecoveryInternals.captureCheckpoint(core.store.state, "0.3.0", `sha256:${"a".repeat(64)}`);
    expect(after.workCommandIds).toHaveLength(0);
    let writes = 0;
    const owned = { leaseOwner: null, leaseExpiresAt: null, resultId: "accepted-result", phase: "committed", now: new Date(), xid: "1" };
    const query = (locked = false) => {
      let table: unknown;
      const q: any = { from: (value: unknown) => { table = value; return q; }, where: () => q, for: () => q, limit: () => q,
        then: (yes: any, no: any) => Promise.resolve(locked ? [owned] : table === environmentLeases ? [] : table === issues
          ? [{ executionRunId: null }] : []).then(yes, no) };
      return q;
    };
    const db: any = { select: () => query(), $with: () => ({ as: () => ({}) }), with: () => ({ select: () => query(true) }),
      transaction: async (operation: any) => operation(db),
      delete: () => ({ where: async () => { writes++; } }),
      insert: () => ({ values: () => ({ onConflictDoUpdate: async () => { writes++; } }) }) };
    const write = nativeRunnerCheckpointWriter(db, { companyId: "company", issueId: "issue", runId: identity.runId,
      authorityRunId: identity.runId, bootId: "boot", leaseOwner: "expired-owner", generation: 1 });
    await expect(write(before)).rejects.toThrow("native_runner_checkpoint_owner_lost");
    await expect(write(after)).rejects.toThrow("native_runner_checkpoint_owner_lost");
    expect(writes).toBe(0);
  } finally { await core.stop(); rmSync(root, { recursive: true, force: true }); }
});

// Keep reason: compaction must never resurrect removed commands or lose its durable hand-over mark.
it("stores compaction removals and restores the same marked journal through the server checkpoint path", async () => {
  const root = mkdtempSync(join(tmpdir(), "server-compacted-store-"));
  let saved: string;
  if (process.env.PAPERCLIP_JOURNAL_UPGRADE_FIXTURE) saved = readFileSync(process.env.PAPERCLIP_JOURNAL_UPGRADE_FIXTURE, "utf8");
  else {
    // Only a storage fixture. The acceptance run supplies the actual old-code
    // journal; semantic dispatch and trace ordering have separate wire cells.
    const identity = { runId: "store-run", runnerInstanceId: "store-runner", environmentLeaseId: "store-lease",
      normalizedSessionId: "store-session", turnId: "store-turn", itemId: "store-item" };
    const draft = new DurablePrpControlPlane({ stateDirectory: join(root, "fixture"), identity,
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    try {
      draft.queueCommand("run.prepare");
      for (let index = 1; index < 500; index++) {
        const payload = { callId: `store-call-${index}`, operationId: "get_task_context", correlation: {
          runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId } };
        const command = draft.queueCommand("semantic_tool.result", payload);
        command.status = "completed";
        command.result = { commandId: command.commandId, commandType: command.type, controllerSeq: command.controllerSeq,
          status: "completed", result: {} };
        draft.store.state.commandDeliveryCounts[command.commandId] = 1;
        const event = { sourceSeq: index, sourceEventId: `store-result-${index}`, eventType: "semantic_tool.result",
          priority: 0 as const, payload: { semantic_tool: { ...payload, phase: "result" } } };
        draft.store.state.committedEvents.push({ ...event, envelope: { payload: event }, deliveryCount: 1, logicalEffectCount: 1 });
        draft.store.state.ackedSourceSeq = index;
      }
      draft.store.state.committedEvents.push({ sourceSeq: 500, sourceEventId: "store-turn-closed", eventType: "turn.completed", priority: 0,
        envelope: { payload: { ...identity, eventType: "turn.completed", payload: {} } }, deliveryCount: 1, logicalEffectCount: 1 });
      draft.store.state.ackedSourceSeq = 500;
      saved = JSON.stringify(draft.store.state);
    } finally { await draft.stop(); }
  }
  const identity = JSON.parse(saved).identity;
  const rows = new Map<string, any>();
  const owner = { companyId: "company", issueId: "issue", runId: identity.runId, authorityRunId: identity.runId,
    bootId: "boot", leaseOwner: "owner", generation: 1 };
  const owned = { leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000), now: new Date(), xid: "1", resultId: null, phase: "observed" };
  const query = (selection?: any, lock = false) => {
    const q: any = { from: () => q, where: () => q, for: () => q, limit: () => q,
      then: (yes: any, no: any) => Promise.resolve(lock || selection?.leaseOwner ? [owned]
        : selection?.material ? (rows.has("header") ? [rows.get("header")] : []) : [...rows.values()]).then(yes, no) };
    return q;
  };
  const valuesIn = (value: any): unknown[] => Array.isArray(value) ? value.flatMap(valuesIn)
    : value && typeof value === "object" ? ("value" in value ? valuesIn(value.value)
      : "queryChunks" in value ? valuesIn(value.queryChunks) : []) : [value];
  const db: any = {
    select: query,
    $with: () => ({ as: () => ({}) }),
    with: () => ({ select: (selection: any) => query(selection, true) }),
    transaction: async (fn: any) => fn(db),
    delete: () => ({ where: async (condition: any) => {
      const parts = valuesIn(condition).filter((v): v is string => typeof v === "string" && /^(command|event):\d+$/.test(v));
      if (!parts.length) rows.clear(); else for (const part of parts) rows.delete(part);
    } }),
    insert: () => ({ values: (parts: any[]) => ({ onConflictDoUpdate: async () => { for (const part of parts) rows.set(part.part, part); } }) }),
  };
  const options = { stateDirectory: join(root, "control-plane"), identity, expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` };
  let core = new DurablePrpControlPlane(options);
  let restored: DurablePrpControlPlane | undefined;
  try {
    writeFileSync(core.store.path, saved, { mode: 0o600 });
    await core.stop();
    core = new DurablePrpControlPlane(options);
    core.setCheckpointPersistence(nativeRunnerCheckpointWriter(db, owner));
    await core.flushCheckpoint();
    expect(rows.has("command:2")).toBe(true);
    core.queueCommand("session.snapshot");
    await core.flushCheckpoint();
    expect(rows.has("command:2")).toBe(false);
    const checkpoint = await loadNativeRunnerCheckpoint(db, owner);
    expect(checkpoint).not.toBeNull();
    const header = JSON.parse(checkpoint!.records.get("header")!);
    expect(header.state).toMatchObject({ compactedCommandCount: 372, highestCompactedControllerSeq: 373 });
    checkpoint!.restoreSessionDirectory(join(root, "restored"));
    restored = new DurablePrpControlPlane({ ...options, stateDirectory: join(root, "restored", "control-plane") });
    expect(restored.store.state.commands).toEqual(core.store.state.commands);
    expect(restored.store.state.committedEvents).toEqual(core.store.state.committedEvents);
    expect(runnerdStateHasNoProviderTurn(restored.store.state as any)).toBe(false);
    expect(runnerdStateIsIncompleteBootstrap(restored.store.state as any)).toBe(false);
  } finally { await core.stop(); await restored?.stop(); rmSync(root, { recursive: true, force: true }); }
});
