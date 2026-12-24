import { randomUUID } from "node:crypto";
import { expect, it } from "vitest";
import {
  nativeCheckpointRetirement,
  readNativeCheckpointRetirement,
} from "./native-runner-checkpoint-retirement.js";

const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;

// Vendored from b820330e (the public fork base before the proof reader): a
// build with this reader refuses a retirement that carries the proof key.
function readBaseNativeCheckpointRetirement(
  value: unknown,
  binding: { companyId: string; runId: string },
): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (
    typeof record.schema !== "string" ||
    !record.schema.startsWith("paperclip.native-runner-checkpoint-retirement.")
  )
    return null;
  if (
    record.schema !== "paperclip.native-runner-checkpoint-retirement.v1" ||
    Object.keys(record).sort().join(",") !==
      "agentId,companyId,retiredAt,runIds,schema,sessionId" ||
    record.companyId !== binding.companyId ||
    typeof record.agentId !== "string" ||
    !uuid.test(record.agentId) ||
    typeof record.sessionId !== "string" ||
    !record.sessionId ||
    record.sessionId.length > 4096 ||
    !Array.isArray(record.runIds) ||
    !record.runIds.length ||
    record.runIds.length > 100 ||
    !record.runIds.every((id) => typeof id === "string" && uuid.test(id)) ||
    new Set(record.runIds).size !== record.runIds.length ||
    !record.runIds.includes(binding.runId) ||
    typeof record.retiredAt !== "string" ||
    !Number.isFinite(Date.parse(record.retiredAt))
  ) {
    throw new Error("native_runner_checkpoint_retirement_invalid");
  }
  return record;
}

it.each([
  "invalid_uuid",
  "foreign_company",
  "foreign_run",
  "duplicate",
  "overflow",
  "missing_agent",
  "future_schema",
  "invalid_time",
  "unknown_key",
])("refuses malformed or foreign checkpoint retirement: %s", (kind) => {
  const companyId = randomUUID(),
    runId = randomUUID();
  const value: Record<string, unknown> = nativeCheckpointRetirement({
    companyId,
    runIds: [runId],
    agentId: randomUUID(),
    sessionId: randomUUID(),
  });
  if (kind === "invalid_uuid") value.agentId = "------------------------------------";
  if (kind === "foreign_company") value.companyId = randomUUID();
  if (kind === "foreign_run") value.runIds = [randomUUID()];
  if (kind === "duplicate") value.runIds = [runId, runId];
  if (kind === "overflow")
    value.runIds = [runId, ...Array.from({ length: 100 }, () => randomUUID())];
  if (kind === "missing_agent") delete value.agentId;
  if (kind === "future_schema")
    value.schema = "paperclip.native-runner-checkpoint-retirement.v2";
  if (kind === "invalid_time") value.retiredAt = "not a timestamp";
  if (kind === "unknown_key") value.extra = true;
  expect(() =>
    readNativeCheckpointRetirement(value, { companyId, runId }),
  ).toThrow("native_runner_checkpoint_retirement_invalid");
});
it("cross-build (a): the base reader refuses a proof-keyed retirement record", () => {
  const companyId = randomUUID();
  const runId = randomUUID();
  const sessionId = randomUUID();
  const value = {
    schema: "paperclip.native-runner-checkpoint-retirement.v1",
    companyId,
    agentId: randomUUID(),
    sessionId,
    runIds: [runId],
    retiredAt: new Date().toISOString(),
    archives: [{
      runId,
      objectKey: `${companyId}/native-runner-checkpoint-archive/v1/${sessionId}/${runId}/proof.json`,
      versionId: null,
      byteSize: 2,
      sha256: "a".repeat(64),
      parts: [],
    }],
  };
  expect(() => readBaseNativeCheckpointRetirement(value, { companyId, runId }))
    .toThrow("native_runner_checkpoint_retirement_invalid");
  expect(readNativeCheckpointRetirement(value, { companyId, runId })).not.toBeNull();
});

it("keeps ordinary encrypted checkpoint materials outside the retirement contract", () => {
  expect(
    readNativeCheckpointRetirement(
      { provider: "local_encrypted", ciphertext: "existing material" },
      { companyId: randomUUID(), runId: randomUUID() },
    ),
  ).toBeNull();
});
