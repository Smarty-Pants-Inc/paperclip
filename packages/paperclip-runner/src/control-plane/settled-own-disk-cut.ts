import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

/** Server-verified Pi own-disk cut, never inferred from an agent/provider option or lifecycle string.
 * Digests bind immutable source evidence; they are not authentication keys. No transcript/environment is carried. */
export interface SettledOwnDiskProjection {
  schema: "paperclip.pi-own-disk-projection.v1";
  attemptId: string;
  source: DurableRecoveryIdentity;
  targetRunId: string;
  targetLeaseId: string;
  providerLeaseId: string;
  claimSha256: string;
  bootId: string;
  runnerStateSha256: string;
  runnerStateValueSha256: string;
  controllerStateValueSha256: string;
  providerStateSha256: string;
  processMarkerSha256: string;
  receiptSha256: string;
  identitySha256: string;
  ancillaryStateSha256: string;
  sessionSha256: string;
  sessionBytes: number;
}
export interface SettledOwnDiskCut {
  proof: SettledOwnDiskProjection;
  /** Rechecks current/prior authority, process absence and exact carried session after awaits. */
  revalidate: () => Promise<void>;
}
const fields = ["runId", "normalizedSessionId", "runnerInstanceId", "environmentLeaseId", "turnId", "itemId"] as const;
const keys = ["schema", "attemptId", "source", "targetRunId", "targetLeaseId", "providerLeaseId", "claimSha256", "bootId",
  "runnerStateSha256", "runnerStateValueSha256", "controllerStateValueSha256", "providerStateSha256", "processMarkerSha256", "receiptSha256", "identitySha256", "ancillaryStateSha256", "sessionSha256", "sessionBytes"] as const;
const id = (value: unknown): value is string => typeof value === "string" && value.length > 0 && value.length <= 512 && !/[\u0000-\u001f]/u.test(value);
const digest = (value: unknown) => typeof value === "string" && /^sha256:[a-f0-9]{64}$/u.test(value);

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value !== null && typeof value === "object") return `{${Object.keys(value).sort().map(key =>
    `${JSON.stringify(key)}:${canonical((value as Record<string, unknown>)[key])}`).join(",")}}`;
  return JSON.stringify(value);
}
export function ownDiskRunnerValueSha256(state: unknown): string {
  return `sha256:${createHash("sha256").update(canonical(state)).digest("hex")}`;
}

/** Internal validation shared by rotation and its never-OK guards. Ordinary suspended states remain unchanged;
 * a derived projection cannot pass any stock caller that lacks the exact checked Pi cut. */
export function assertSettledOwnDiskControllerState(state: unknown, proof: SettledOwnDiskProjection | undefined): void {
  if (proof && ownDiskRunnerValueSha256(state) !== proof.controllerStateValueSha256) {
    throw new Error("native_runner_own_disk_controller_changed");
  }
}

export function assertSettledOwnDiskProjection(input: {
  state: Record<string, unknown>;
  source: DurableRecoveryIdentity;
  targetRunId: string;
  provider: string;
  cut?: SettledOwnDiskProjection;
}): void {
  const projected = input.state.settledOwnDiskProjection;
  if (projected === undefined && input.cut === undefined) return;
  const cut = input.cut;
  const refuse = (): never => { throw new Error("native_runner_own_disk_projection_unproven"); };
  if (!cut || input.provider !== "pi_rpc" || cut.schema !== "paperclip.pi-own-disk-projection.v1"
    || Object.keys(cut).length !== keys.length || !keys.every(key => Object.hasOwn(cut, key))
    || typeof cut.attemptId !== "string" || !/^[a-f0-9-]{36}$/u.test(cut.attemptId)
    || !id(cut.targetRunId) || cut.targetRunId !== input.targetRunId || cut.targetRunId === input.source.runId
    || !id(cut.targetLeaseId) || !id(cut.providerLeaseId)
    || typeof cut.bootId !== "string" || !/^[-a-f0-9]{16,64}$/u.test(cut.bootId)
    || ![cut.claimSha256, cut.runnerStateSha256, cut.runnerStateValueSha256, cut.controllerStateValueSha256, cut.providerStateSha256, cut.processMarkerSha256,
      cut.receiptSha256, cut.identitySha256, cut.ancillaryStateSha256, cut.sessionSha256].every(digest)
    || !Number.isSafeInteger(cut.sessionBytes) || cut.sessionBytes <= 0
    || !cut.source || Object.keys(cut.source).length !== fields.length
    || fields.some(field => !id(cut.source[field]) || cut.source[field] !== input.source[field] || input.state[field] !== input.source[field])
    || input.state.schema !== "paperclip.runner.durable.state.v1" || input.state.lifecycle !== "suspended"
    || !isDeepStrictEqual(projected, cut)) return refuse();
  // A projection changes only this lifecycle and adds its proof. No delivery ledger, command,
  // sequence, provider-active field or other source value may be rewritten to make it pass.
  const original: Record<string, unknown> = { ...input.state, lifecycle: "ready" };
  delete original.settledOwnDiskProjection;
  if (ownDiskRunnerValueSha256(original) !== cut.runnerStateValueSha256) refuse();
}
