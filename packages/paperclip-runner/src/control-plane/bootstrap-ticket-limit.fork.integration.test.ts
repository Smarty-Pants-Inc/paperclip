// Fork: a sign-in ticket may last 150 s only for a Runner reached at a sandbox provider's own address; on any other way
// the control plane refuses more than 60 s. The longer time changes nothing else: one run, one Runner build, one use, and
// a warm transition's ticket still ends with its box lease.
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, expect, it } from "vitest";
import { DurablePrpControlPlane, durableRecoveryInternals } from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = { runnerInstanceId: "runner", environmentLeaseId: "lease", runId: "run",
  normalizedSessionId: "session", turnId: "turn", itemId: "item" };
const build = { version: "0.4.0", digest: `sha256:${"a".repeat(64)}` };
const OTHER_WAYS = [["an SSH tunnel", "ssh_loopback_websocket"], ["a way that is not named", undefined]] as const;
const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");

let root: string, core: DurablePrpControlPlane;
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), "ticket-limit-"));
  core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest });
});
afterEach(async () => { await core.stop(); rmSync(root, { recursive: true, force: true }); });

const newest = () => Object.values(core.store.state.tickets).at(-1)!;

/** A run change that both sides prepared and neither finished, on a box lease with this long to live. */
function preparedTransition(leaseMs: number) {
  const next = { ...identity, runId: "next-run", turnId: "next-turn", itemId: "next-item" };
  const connection = { mode: "connect", connectUrl: "ws://127.0.0.1:1/runner" };
  // Queued with its next owner written in after: the queue itself asks for a live Runner first, and none runs here.
  core.queueCommand("run.attach", { provider: { kind: "mock" } }, "attach");
  const command = core.store.state.commands.at(-1)!;
  command.payload.paperclipNextAuthority = { identity: next, connection };
  const expiresAtUnixMs = Date.now() + leaseMs, credentialId = `sha256:${"c".repeat(64)}`;
  core.store.state.leases[credentialId] = { recordId: "lease-record", credentialId, authKeyDigest: `sha256:${"d".repeat(64)}`, leaseId: "box-lease",
    identity: structuredClone(identity), protocolVersion: 1, expiresAt: new Date(expiresAtUnixMs).toISOString(), expiresAtUnixMs, revocationEpoch: 0, revokedAt: null };
  const result = { commandId: command.commandId, commandType: command.type, controllerSeq: command.controllerSeq, status: "completed", result: { attached: true } };
  const { status: _status, result: _result, ...queued } = command;
  const wire = { ...queued, deadlineAt: null, precondition: null };
  const body = { schema: "paperclip.runner.warm-transition.v1", oldIdentity: identity, newIdentity: next, commandId: command.commandId,
    controllerSeq: command.controllerSeq, commandFingerprint: sha256(durableRecoveryInternals.controllerJson(wire)),
    resultDigest: sha256(durableRecoveryInternals.canonicalJson(result)), oldAckedSourceSeq: core.store.state.ackedSourceSeq, connection,
    runnerVersion: build.version, runnerDigest: build.digest, leaseId: "box-lease", leaseExpiresAtUnixMs: expiresAtUnixMs, leaseRevocationEpoch: 0 };
  const transitionId = sha256(durableRecoveryInternals.canonicalJson(body));
  return { leaseEnd: expiresAtUnixMs, input: { transitionId, runnerState: { schema: "paperclip.runner.durable.state.warm-transition.v1", ...identity,
    ackedSourceSeq: core.store.state.ackedSourceSeq, nextSourceSeq: core.store.state.ackedSourceSeq + 1, outbox: [], pendingTerminalDelivery: null,
    warmTransition: { receipt: { ...body, transitionId }, phase: "prepared", command: wire, result } } } };
}

it("allows 150 s, and no more, for a provider's address", () => {
  const from = Date.now();
  core.issueBootstrapTicket(150_000, "authenticated_websocket");
  expect(newest().expiresAtUnixMs - from).toBeGreaterThanOrEqual(150_000);
  expect(newest()).toMatchObject({ identity, runnerVersion: build.version, runnerDigest: build.digest, usedAt: null });
  expect(() => core.issueBootstrapTicket(150_001, "authenticated_websocket")).toThrow("Durable PRP bootstrap TTL is invalid.");
});

it.each(OTHER_WAYS)("refuses more than 60 s for %s", (_way, kind) => {
  core.issueBootstrapTicket(60_000, kind);
  const made = Object.keys(core.store.state.tickets);
  expect(() => core.issueBootstrapTicket(60_001, kind)).toThrow("Durable PRP bootstrap TTL is invalid.");
  expect(() => core.issueBootstrapTicket(150_000, kind)).toThrow("Durable PRP bootstrap TTL is invalid.");
  expect(Object.keys(core.store.state.tickets)).toEqual(made);
});

it.each(OTHER_WAYS)("refuses more than 60 s for a warm transition on %s", (_way, kind) => {
  const { input } = preparedTransition(3_600_000);
  expect(() => core.issueWarmTransitionBootstrapTicket(input, 60_001, kind)).toThrow("Warm transition bootstrap snapshot proof is not authorized.");
  expect(core.store.state.tickets).toEqual({});
  const from = Date.now();
  core.issueWarmTransitionBootstrapTicket(input, 60_000, kind);
  expect(newest().expiresAtUnixMs - from).toBeLessThan(65_000);
});

it("ends a warm transition's 150 s ticket with its box lease", () => {
  const { input, leaseEnd } = preparedTransition(90_000);
  core.issueWarmTransitionBootstrapTicket(input, 150_000, "authenticated_websocket");
  expect(newest()).toMatchObject({ expiresAtUnixMs: leaseEnd, usedAt: null, warmTransitionId: input.transitionId });
});
