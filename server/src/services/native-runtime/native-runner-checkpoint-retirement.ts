const schema = "paperclip.native-runner-checkpoint-retirement.v1";
export const MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS = 100;
// Fork: a later build records where a retired checkpoint was archived. This build reads that form and never writes it.
type ArchiveProof = {
  runId: string;
  objectKey: string;
  versionId: string | null;
  byteSize: number;
  sha256: string;
  parts: { part: string; bytes: number; sha256: string }[];
};

export type NativeCheckpointRetirement = {
  schema: typeof schema;
  companyId: string;
  agentId: string;
  sessionId: string;
  runIds: string[];
  retiredAt: string;
  archives?: ArchiveProof[];
};
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
const hexDigest = /^[a-f0-9]{64}$/;

function validArchiveProof(
  value: unknown,
  companyId: string,
  sessionId: string,
  runIds: Set<string>,
): value is ArchiveProof {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proof = value as Record<string, unknown>;
  if (Object.keys(proof).sort().join(",") !== "byteSize,objectKey,parts,runId,sha256,versionId") return false;
  if (typeof proof.runId !== "string" || !runIds.has(proof.runId)) return false;
  const prefix = `${companyId}/native-runner-checkpoint-archive/v1/${sessionId}/${proof.runId}/`;
  if (typeof proof.objectKey !== "string" || proof.objectKey.length > 4096 || proof.objectKey.includes("..")
    || !proof.objectKey.startsWith(prefix) || !proof.objectKey.endsWith(".json")) return false;
  if (proof.versionId !== null && (typeof proof.versionId !== "string"
    || !proof.versionId.length || proof.versionId.length > 4096)) return false;
  if (typeof proof.byteSize !== "number" || !Number.isSafeInteger(proof.byteSize) || proof.byteSize <= 0) return false;
  if (typeof proof.sha256 !== "string" || !hexDigest.test(proof.sha256)) return false;
  if (!Array.isArray(proof.parts)) return false;
  const seen = new Set<string>();
  for (const part of proof.parts) {
    if (!part || typeof part !== "object" || Array.isArray(part)) return false;
    if (Object.keys(part).sort().join(",") !== "bytes,part,sha256") return false;
    if (typeof part.part !== "string" || !part.part.length || part.part.length > 4096 || seen.has(part.part)) return false;
    if (!Number.isSafeInteger(part.bytes) || part.bytes < 0) return false;
    if (typeof part.sha256 !== "string" || !hexDigest.test(part.sha256)) return false;
    seen.add(part.part);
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
  // Fork: exactly one of two key sets; anything else is still refused.
  const withProofs = keys === "agentId,archives,companyId,retiredAt,runIds,schema,sessionId";
  if (
    record.schema !== schema ||
    (!withProofs && keys !== "agentId,companyId,retiredAt,runIds,schema,sessionId") ||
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
  // Fork: one valid archive entry for every retired run.
  if (withProofs) {
    const { archives, runIds, sessionId } = record;
    if (!Array.isArray(archives) || archives.length !== runIds.length) {
      throw new Error("native_runner_checkpoint_retirement_invalid");
    }
    const remaining = new Set<string>(runIds);
    for (const proof of archives) {
      if (!validArchiveProof(proof, binding.companyId, sessionId, remaining)) {
        throw new Error("native_runner_checkpoint_retirement_invalid");
      }
      remaining.delete(proof.runId);
    }
  }
  return record as NativeCheckpointRetirement;
}
export function nativeCheckpointRetirement(
  input: Omit<NativeCheckpointRetirement, "schema" | "retiredAt" | "archives">,
): NativeCheckpointRetirement {
  const record: NativeCheckpointRetirement = {
    // Fork: named fields only, so an archive list read from a later build is never written back.
    companyId: input.companyId,
    agentId: input.agentId,
    sessionId: input.sessionId,
    runIds: [...input.runIds],
    schema,
    retiredAt: new Date().toISOString(),
  };
  readNativeCheckpointRetirement(record, {
    companyId: input.companyId,
    runId: input.runIds[0],
  });
  return record;
}
