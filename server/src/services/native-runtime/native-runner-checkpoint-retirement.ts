const schema = "paperclip.native-runner-checkpoint-retirement.v1";
export const MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS = 100;
export type NativeCheckpointArchiveProofPart = {
  part: string;
  bytes: number;
  sha256: string;
};
export type NativeCheckpointArchiveProof = {
  runId: string;
  objectKey: string;
  versionId: string | null;
  byteSize: number;
  sha256: string;
  parts: NativeCheckpointArchiveProofPart[];
};
export type NativeCheckpointRetirement = {
  schema: typeof schema;
  companyId: string;
  agentId: string;
  sessionId: string;
  runIds: string[];
  retiredAt: string;
  archives?: NativeCheckpointArchiveProof[];
};
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
const hexDigest = /^[a-f0-9]{64}$/;
const archivePrefix = "native-runner-checkpoint-archive/v1";

function validArchiveProof(
  value: unknown,
  record: { companyId: string; sessionId: string; runIds: string[] },
): value is NativeCheckpointArchiveProof {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Record<string, unknown>;
  if (Object.keys(proof).sort().join(",") !== "byteSize,objectKey,parts,runId,sha256,versionId") return false;
  if (typeof proof.runId !== "string" || !uuid.test(proof.runId) || !record.runIds.includes(proof.runId)) return false;
  if (typeof proof.objectKey !== "string" || proof.objectKey.length > 4096 || proof.objectKey.includes("..")
    || !proof.objectKey.startsWith(`${record.companyId}/${archivePrefix}/${record.sessionId}/${proof.runId}/`)
    || !proof.objectKey.endsWith(".json")) return false;
  if (!(proof.versionId === null
    || typeof proof.versionId === "string" && proof.versionId.length > 0 && proof.versionId.length <= 4096)) return false;
  if (!Number.isSafeInteger(proof.byteSize) || (proof.byteSize as number) <= 0) return false;
  if (typeof proof.sha256 !== "string" || !hexDigest.test(proof.sha256)) return false;
  if (!Array.isArray(proof.parts)) return false;
  const seen = new Set<string>();
  for (const part of proof.parts) {
    if (!part || typeof part !== "object" || Array.isArray(part)) return false;
    const entry = part as Record<string, unknown>;
    if (Object.keys(entry).sort().join(",") !== "bytes,part,sha256") return false;
    if (typeof entry.part !== "string" || entry.part.length === 0 || entry.part.length > 4096 || seen.has(entry.part)) return false;
    if (!Number.isSafeInteger(entry.bytes) || (entry.bytes as number) < 0) return false;
    if (typeof entry.sha256 !== "string" || !hexDigest.test(entry.sha256)) return false;
    seen.add(entry.part);
  }
  return true;
}

export function readNativeCheckpointRetirement(
  value: unknown,
  binding: { companyId: string; runId: string },
): NativeCheckpointRetirement | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (
    typeof record.schema !== "string" ||
    !record.schema.startsWith("paperclip.native-runner-checkpoint-retirement.")
  )
    return null;
  const keys = Object.keys(record).sort().join(",");
  const legacyKeys = "agentId,companyId,retiredAt,runIds,schema,sessionId";
  const proofKeys = "agentId,archives,companyId,retiredAt,runIds,schema,sessionId";
  if (
    record.schema !== schema ||
    (keys !== legacyKeys && keys !== proofKeys) ||
    record.companyId !== binding.companyId ||
    typeof record.agentId !== "string" ||
    !uuid.test(record.agentId) ||
    typeof record.sessionId !== "string" ||
    !record.sessionId ||
    record.sessionId.length > 4096 ||
    !Array.isArray(record.runIds) ||
    !record.runIds.length ||
    record.runIds.length > MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS ||
    !record.runIds.every((id) => typeof id === "string" && uuid.test(id)) ||
    new Set(record.runIds).size !== record.runIds.length ||
    !record.runIds.includes(binding.runId) ||
    typeof record.retiredAt !== "string" ||
    !Number.isFinite(Date.parse(record.retiredAt))
  ) {
    throw new Error("native_runner_checkpoint_retirement_invalid");
  }
  if (keys === proofKeys) {
    const archives = record.archives;
    if (!Array.isArray(archives) || archives.length !== record.runIds.length
      || !archives.every(entry => validArchiveProof(entry, {
        companyId: record.companyId as string,
        sessionId: record.sessionId as string,
        runIds: record.runIds as string[],
      }))
      || new Set(archives.map((entry: NativeCheckpointArchiveProof) => entry.runId)).size !== archives.length) {
      throw new Error("native_runner_checkpoint_retirement_invalid");
    }
  }
  return record as NativeCheckpointRetirement;
}
export function nativeCheckpointRetirement(
  input: Omit<NativeCheckpointRetirement, "schema" | "retiredAt">,
): NativeCheckpointRetirement {
  const record: NativeCheckpointRetirement = {
    ...input,
    runIds: [...input.runIds],
    ...(input.archives ? { archives: input.archives.map(proof => ({
      ...proof,
      parts: proof.parts.map(part => ({ ...part })),
    })) } : {}),
    schema,
    retiredAt: new Date().toISOString(),
  };
  readNativeCheckpointRetirement(record, {
    companyId: input.companyId,
    runId: input.runIds[0],
  });
  return record;
}
