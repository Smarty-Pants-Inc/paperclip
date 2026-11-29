import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { assertSettledOwnDiskControllerState, assertSettledOwnDiskProjection, ownDiskRunnerValueSha256, type SettledOwnDiskProjection } from "./settled-own-disk-cut.js";
import { isSettledReleasedRunnerCut } from "../live/runnerd-codex-transport.js";

function fixture() {
  const source = { runnerInstanceId: "runner", environmentLeaseId: "source-lease", runId: "accepted-run",
    normalizedSessionId: "same-conversation", turnId: "binding-turn", itemId: "binding-item" };
  const original = { schema: "paperclip.runner.durable.state.v1", ...source, lifecycle: "ready", outbox: [],
    nextSourceSeq: 5, ackedSourceSeq: 4, pendingTerminalDelivery: null, pendingProviderCleanup: null,
    processedCommands: { finished: { commandType: "turn.start", status: "completed", result: { status: "ok" } } }, recoverableFailure: null };
  const digest = `sha256:${"a".repeat(64)}`;
  const cut: SettledOwnDiskProjection = { schema: "paperclip.pi-own-disk-projection.v1", attemptId: randomUUID(), source,
    targetRunId: "next-run", targetLeaseId: "new-lease", providerLeaseId: "same-provider-allocation", claimSha256: digest,
    bootId: randomUUID(), runnerStateSha256: digest, runnerStateValueSha256: ownDiskRunnerValueSha256(original), controllerStateValueSha256: digest,
    providerStateSha256: digest, processMarkerSha256: digest, receiptSha256: digest, identitySha256: digest, ancillaryStateSha256: digest,
    sessionSha256: digest, sessionBytes: 100 };
  const state: Record<string, unknown> = { ...structuredClone(original), settledOwnDiskProjection: structuredClone(cut) };
  const input = { state, source, targetRunId: cut.targetRunId, provider: "pi_rpc", cut };
  return { original, input };
}

describe("checked own-disk projection at PRP authority rotation", () => {
  it("accepts only the exact Pi cut without rewriting any source value or its ready lifecycle", () => {
    const { original, input } = fixture(); const before = structuredClone(input);
    expect(() => assertSettledOwnDiskProjection(input)).not.toThrow();
    expect(input).toEqual(before); expect(original.lifecycle).toBe("ready");
  });
  it("binds the exact controller cut, not just the Runner projection", () => {
    const { input } = fixture(), controller = { identity: input.source, commands: [{ status: "completed" }] };
    input.cut.controllerStateValueSha256 = ownDiskRunnerValueSha256(controller);
    expect(() => assertSettledOwnDiskControllerState(controller, input.cut)).not.toThrow();
    expect(() => assertSettledOwnDiskControllerState({ ...controller, commands: [{ status: "pending" }] }, input.cut))
      .toThrow("native_runner_own_disk_controller_changed");
    expect(() => assertSettledOwnDiskControllerState(controller, undefined)).not.toThrow();
  });
  it("does not change the stock suspended path when no projection/cut exists", () => {
    const { input } = fixture(); delete input.state.settledOwnDiskProjection; input.state.lifecycle = "suspended";
    expect(() => assertSettledOwnDiskProjection({ ...input, provider: "codex", cut: undefined })).not.toThrow();
  });
  it.each(["no-cut", "no-projection", "wrong-provider", "wrong-target", "same-run", "foreign-source", "foreign-state", "extra-key", "bad-digest", "bad-size", "wrong-schema", "faked-suspension"])(
    "refuses an unproven projection: %s", mode => {
      const { input } = fixture();
      if (mode === "no-cut") input.cut = undefined as never;
      if (mode === "no-projection") delete input.state.settledOwnDiskProjection;
      if (mode === "wrong-provider") input.provider = "codex";
      if (mode === "wrong-target") input.targetRunId = "other-run";
      if (mode === "same-run") { input.targetRunId = input.source.runId; input.cut.targetRunId = input.source.runId; }
      if (mode === "foreign-source") input.cut.source = { ...input.source, runnerInstanceId: "foreign" };
      if (mode === "foreign-state") input.state.environmentLeaseId = "foreign";
      if (mode === "extra-key") Object.assign(input.cut, { environment: { key: "forbidden" } });
      if (mode === "bad-digest") input.cut.receiptSha256 = "not-a-sha";
      if (mode === "bad-size") input.cut.sessionBytes = -1;
      if (mode === "wrong-schema") input.state.schema = "paperclip.runner.durable.state.v0";
      if (mode === "faked-suspension") input.state.lifecycle = "suspended";
      expect(() => assertSettledOwnDiskProjection(input)).toThrow("native_runner_own_disk_projection_unproven");
    });
  it.each(["outbox", "nextSourceSeq", "processedCommands", "pendingTerminalDelivery", "activeProviderTurnId"])(
    "cannot rewrite %s while sealing an otherwise matching source", field => {
      const { input } = fixture(); input.state[field] = field === "nextSourceSeq" ? 900 : { changed: true };
      expect(() => assertSettledOwnDiskProjection(input)).toThrow("native_runner_own_disk_projection_unproven");
    });
  it("cannot relabel an active source as a settled cut even with its own matching value digest", () => {
    const { original, input } = fixture();
    input.cut.runnerStateValueSha256 = ownDiskRunnerValueSha256({ ...original, lifecycle: "turn_active" });
    input.state.settledOwnDiskProjection = structuredClone(input.cut);
    expect(() => assertSettledOwnDiskProjection(input)).toThrow("native_runner_own_disk_projection_unproven");
  });
  it("is insensitive to harmless JSON member order, not payload changes", () => {
    const { input } = fixture(); input.state = Object.fromEntries(Object.entries(input.state).reverse());
    input.state.settledOwnDiskProjection = Object.fromEntries(Object.entries(input.cut).reverse());
    expect(() => assertSettledOwnDiskProjection(input)).not.toThrow();
  });
  it("never passes a derived projection off as an actual released-runner cut", () => {
    const { input } = fixture();
    expect(isSettledReleasedRunnerCut(input.state, input.source)).toBe(false);
    expect(isSettledReleasedRunnerCut({ ...input.state, lifecycle: "suspended" }, input.source)).toBe(false);
  });
});
