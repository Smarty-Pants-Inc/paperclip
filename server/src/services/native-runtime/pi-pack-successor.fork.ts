import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { canonicalProviderPackJson, providerPackProxy, type AdmittedProviderPackReceipt, type ProviderPackIdentity } from "./provider-pack-compatibility.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { verifiedProviderPackAdmissionReceipt } from "./remote-provider-pack.js";
import type { ProviderPackBinding } from "./remote-provider-pack-authority.js";

export type PiPackPredecessor = { runId: string; providerPackDigest: string; successorDigest: string };
export type ColdPiLaunch<T> = { runId: string; sourceRunId: string; receipt: AdmittedProviderPackReceipt; candidate: T };

/** The mapped pack, not the saved workspace, must declare this exact predecessor.
 * A bad optional declaration must not invalidate an otherwise usable saved pack. */
export function declaresPiPredecessor(candidate: ProviderPackIdentity, priorDigest: string): boolean {
  const payload = candidate.payload;
  const entries = (payload as { predecessors?: unknown }).predecessors;
  const runtime = payload.pi_rpc?.runtime.sha256;
  if (!runtime || !Array.isArray(entries) || !entries.length || candidate.digest === priorDigest) return false;
  const seen = new Set<string>();
  for (const entry of entries) {
    if (!entry || typeof entry !== "object" || Object.keys(entry).sort().join() !== "digest,piRuntimeSha256" ||
        typeof entry.digest !== "string" || !/^sha256:[a-f0-9]{64}$/.test(entry.digest) || entry.piRuntimeSha256 !== runtime ||
        seen.has(entry.digest)) return false;
    seen.add(entry.digest);
  }
  return seen.has(priorDigest);
}

/** The original authority has already passed the saved binding and digest checks. */
export function piPredecessorLink(previous: ProviderPackIdentity, launch: ColdPiLaunch<ProviderPackIdentity>): PiPackPredecessor | undefined {
  const { candidate, sourceRunId, runId, receipt } = launch;
  const proxy = providerPackProxy(previous.payload);
  if (sourceRunId === runId || !sourceRunId || !runId || !proxy || previous.digest !== receipt.providerPackDigest ||
      previous.payload.runnerSourceRevision !== receipt.sourceRevision ||
      canonicalProviderPackJson({ ...proxy, providerPackDigest: previous.digest, sourceRevision: previous.payload.runnerSourceRevision }) !== canonicalProviderPackJson(receipt) ||
      !declaresPiPredecessor(candidate, previous.digest) || previous.schema !== candidate.schema ||
      canonicalProviderPackJson(previous.payload.target) !== canonicalProviderPackJson(candidate.payload.target) ||
      previous.payload.pi_rpc?.runtime.sha256 !== candidate.payload.pi_rpc?.runtime.sha256) return undefined;
  return { runId: sourceRunId, providerPackDigest: previous.digest, successorDigest: candidate.digest };
}

/** Never consult the task's environment or take a default pack as an upgrade request. */
export async function readColdPiLaunch<T extends ProviderPackIdentity>(input: {
  db: Db; binding: ProviderPackBinding; runId: string; sourceRunId: string; issueId: string;
  environmentId?: string | null; configuredRoot?: string | null;
  current: () => T; verify: (root: string) => Promise<T>;
}): Promise<ColdPiLaunch<T> | undefined> {
  const { binding, runId, sourceRunId, configuredRoot } = input;
  if (!configuredRoot || !input.environmentId || runId === sourceRunId) return;
  try {
    const mapped = providerPackPathForEnvironment(input.environmentId, {
      PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT,
    });
    if (mapped !== configuredRoot) return;
    const candidate = input.current();
    if (!Object.hasOwn(candidate.payload, "predecessors")) return;
    const [prior] = await input.db.select({ receipt: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmission'`,
      state: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmissionState'` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, sourceRunId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, binding.sessionId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc")));
    if (!prior) return;
    const receipt = verifiedProviderPackAdmissionReceipt({ ...binding, runId: sourceRunId, ...prior });
    if (!receipt || !declaresPiPredecessor(candidate, receipt.providerPackDigest)) return;
    const verified = await input.verify(mapped);
    if (verified.digest !== candidate.digest) return;
    return { runId, sourceRunId, receipt, candidate: verified };
  } catch {
    // This is an optional successor, not an alternative to the retained launch's own verification.
    return;
  }
}
