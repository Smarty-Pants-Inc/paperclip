import { posix } from "node:path";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";

export function unprovenWorkspaceMove(): never {
  throw new NativeCheckpointResumeRefusedError("workspace_rebind_unproven",
    "The saved conversation was kept. Its checkpoint could not be verified against the restored workspace.");
}

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value)
  ? value as Record<string, unknown> : {};
const root = (value: unknown): value is string => typeof value === "string" && value.startsWith("/") && !value.endsWith("/")
  && !value.includes("\0") && posix.normalize(value) === value;
const sha = (value: unknown): value is string => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);

/** Only declared checkpoint paths move. A goal, lineage entry or tool argument that looks like a path is data. */
function paths(checkpoint: Record<string, unknown>, from: string, to: string, manifestDigest: string) {
  const harness = checkpoint.harnessStateDirectory;
  if (harness !== undefined && (!root(harness) || !(harness === from || harness.startsWith(`${from}/`)))) unprovenWorkspaceMove();
  const at = (cwd: string) => ({ workingDirectory: cwd, manifestDigest,
    ...(typeof harness === "string" ? { harnessStateDirectory: cwd + harness.slice(from.length) } : {}) });
  return { old: at(from), next: at(to) };
}

/** The snapshot digest identifies bytes, not a path. Bind it to both allocations through the
 * two successful operations and the exact checkpoint owner's saved run reference. No fallback
 * to the latest save for the workspace, a provisional generation, or a hash of a claimed cwd. */
export async function readNativeWorkspaceRebind(db: Db, input: {
  previousRun: { id: string; runnerProfileJson: unknown } | null;
  companyId: string; agentId: string; issueId: string; runId: string;
  remoteCwd: string; leaseId: string | null | undefined;
}) {
  const { previousRun, companyId, agentId, issueId, runId, remoteCwd } = input;
  const profile = record(previousRun?.runnerProfileJson);
  const checkpoint = record(profile.sessionCheckpoint);
  const provider = record(record(profile.nativeExecutionInput).provider).kind;
  const from = checkpoint.workingDirectory;
  if (!previousRun || !remoteCwd.startsWith("/")) return null;
  const savedRoot = record(profile.remoteWorkspace).remoteCwd;
  if (root(savedRoot) && savedRoot !== remoteCwd && from !== savedRoot) unprovenWorkspaceMove();
  if (typeof from !== "string" || !from.startsWith("/") || from === remoteCwd) return null;
  // Pi RPC resolves the cwd from its history header, regardless of the spawn directory.
  // Keep the conversation intact until the provider can continue in the assigned cwd.
  if (checkpoint.driverKind === "pi_rpc" || provider === "pi_rpc") {
    throw new NativeCheckpointResumeRefusedError("pi_workspace_root_changed",
      "pi_workspace_root_changed: the workspace moved. The saved conversation was kept and was not restarted.");
  }
  // In particular, an ACPX record key binds the old workspace path and digest.
  // Its provider home is not Runner metadata and cannot be rebound here.
  if (provider !== "codex" || checkpoint.driverKind !== "codex_app_server" || checkpoint.providerIdentity != null ||
      !root(from) || !root(remoteCwd) || !input.leaseId) unprovenWorkspaceMove();
  const rows = await db.execute<{
    reference: unknown; operation: Record<string, unknown>; workspace: string; digest: string;
    sha: string; snapshot: string; run: string; environment: string; op: string;
  }>(sql`select r.id as run, r.runner_profile_json->'remoteWorkspace' as reference,
      o.id as op, o.metadata as operation, o.execution_workspace_id as workspace,
      s.id as snapshot, s.manifest_digest as digest, s.sha256 as sha, l.environment_id as environment
    from heartbeat_runs r
    join workspace_operations o on o.company_id = r.company_id and o.heartbeat_run_id = r.id
    join execution_workspace_snapshots s on s.company_id = r.company_id and s.execution_workspace_id = o.execution_workspace_id
      and s.id::text = o.metadata->>'snapshotId' and s.status = 'committed'
    join environment_leases l on l.company_id = r.company_id and l.heartbeat_run_id = r.id
      and l.id::text = o.metadata#>>'{exportCleanup,leaseId}' and l.provider_lease_id = o.metadata#>>'{exportCleanup,providerLeaseId}'
    where r.company_id = ${companyId} and r.agent_id = ${agentId}
      and o.status = 'succeeded' and o.issue_id = ${issueId} and (
        (r.id = ${previousRun.id} and r.native_issue_id = ${issueId} and o.phase = 'remote_workspace_snapshot' and o.metadata->>'boundary' = 'final'
          and r.runner_profile_json->'sessionCheckpoint' = ${JSON.stringify(checkpoint)}::jsonb)
        or (r.id = ${runId} and r.issue_id = ${issueId} and (r.native_issue_id is null or r.native_issue_id = ${issueId})
          and o.phase = 'remote_workspace_restore' and l.id = ${input.leaseId} and l.status = 'active'))
    limit 3`);
  const source = rows.find(row => row.run === previousRun.id), target = rows.find(row => row.run === runId);
  if (rows.length !== 2 || !source || !target || source.workspace !== target.workspace || source.snapshot !== target.snapshot ||
      !sha(source.digest) || !sha(source.sha) || source.digest !== target.digest || source.sha !== target.sha) unprovenWorkspaceMove();
  function checked(row: typeof rows[number], state: "saved" | "prepared", cwd: string) {
    const parsed = remoteWorkspaceRunReferenceSchema.safeParse(row.reference);
    if (!parsed.success) unprovenWorkspaceMove();
    const ref = parsed.data, location = record(row.operation.exportCleanup);
    if (ref.state !== state || ref.remoteCwd !== cwd || ref.workspaceId !== row.workspace || ref.snapshotId !== row.snapshot ||
        row.operation.manifestDigest !== row.digest || row.operation.sha256 !== row.sha || row.operation.epoch !== ref.epoch ||
        location.remoteCwd !== cwd || location.leaseId !== ref.leaseId || location.providerLeaseId !== ref.providerLeaseId ||
        location.environmentId !== row.environment) unprovenWorkspaceMove();
    return ref;
  }
  const saved = checked(source, "saved", from), restored = checked(target, "prepared", remoteCwd);
  if (saved.providerLeaseId === restored.providerLeaseId || saved.leaseId === restored.leaseId ||
      typeof checkpoint.sessionId !== "string" || !checkpoint.sessionId ||
      typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId ||
      typeof record(checkpoint.identity).sessionId !== "string") unprovenWorkspaceMove();
  await assertWorkspaceWriter(db, companyId, runId, restored);
  return { version: 1 as const, companyId, issueId, agentId, runId, sourceRunId: previousRun.id,
    workspaceId: source.workspace, snapshotId: source.snapshot, snapshotSha256: source.sha, manifestDigest: source.digest,
    normalizedSessionId: String(record(checkpoint.identity).sessionId), threadId: checkpoint.sessionId, providerSessionId: checkpoint.providerSessionId,
    saveOperationId: source.op, restoreOperationId: target.op, saved, restored, ...paths(checkpoint, from, remoteCwd, source.digest) };
}

export type NativeWorkspaceRebind = NonNullable<Awaited<ReturnType<typeof readNativeWorkspaceRebind>>>;

/** The operation proves what was restored. Independently fence who owns it now. */
export async function assertWorkspaceWriter(db: Pick<Db, "execute">, companyId: string, runId: string,
  restored: ReturnType<typeof remoteWorkspaceRunReferenceSchema.parse>, lock = false) {
  const { workspaceId, epoch, snapshotId, leaseId, providerLeaseId, remoteCwd } = restored;
  const authority = { epoch, snapshotId, writerRunId: runId, location: { leaseId, providerLeaseId, remoteCwd } };
  const rows = await db.execute(sql`select w.id from execution_workspaces w join environment_leases l
    on l.company_id = w.company_id and l.id = ${leaseId} and l.heartbeat_run_id = ${runId}
      and l.status = 'active' and l.provider_lease_id = ${providerLeaseId}
      and l.environment_id::text = w.metadata#>>'{remoteWorkspace,location,environmentId}'
    where w.company_id = ${companyId} and w.id = ${workspaceId} and w.status = 'active'
      and w.metadata->'remoteWorkspace' @> ${JSON.stringify(authority)}::jsonb
      ${lock ? sql`for share of w, l` : sql``}`);
  if (rows.length !== 1) unprovenWorkspaceMove();
}
