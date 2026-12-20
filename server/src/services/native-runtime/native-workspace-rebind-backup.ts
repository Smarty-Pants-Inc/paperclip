import { createHash, randomUUID } from "node:crypto";
import { cp, lstat, mkdir, readFile, realpath, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { canonicalNativeJson } from "./canonical.js";
import type { NativeHarnessBackupManifest } from "./native-session-executor.js";
import { assertWorkspaceWriter, type NativeWorkspaceRebind, unprovenWorkspaceMove } from "./native-workspace-root-remap.js";

const hash = (bytes: Buffer | string) => `sha256:${createHash("sha256").update(bytes).digest("hex")}`;
const uuid = (id: unknown): id is string => typeof id === "string" && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id);
const receiptPath = (dir: string, id: string) => join(dir, "runner", "workspace-rebindings", `${id}.json`);

async function metadata(file: string, limit: number) {
  const info = await lstat(file);
  if (!info.isFile() || info.size > limit || await realpath(file) !== file) unprovenWorkspaceMove();
  return readFile(file);
}

/** A local rebind is not an independent archive. Accept it only as the exact, recorded
 * transformation of the current durable manifest. Never treat a different archive as its source. */
export async function isWorkspaceReboundCopy(db: Db, companyId: string, scope: string, directory: string,
  manifest: Buffer, source: string) {
  let id: unknown;
  try { id = JSON.parse(manifest.toString("utf8")).workspaceRebindRunId; } catch { return false; }
  if (!uuid(id)) return false;
  const rows = await db.execute<{ receipt: string }>(sql`select runner_profile_json#>>'{workspaceRebindPublication,receiptSha256}' as receipt
    from heartbeat_runs where company_id = ${companyId} and id = ${id}
      and runner_profile_json#>>'{workspaceRebindPublication,scopeDigest}' = ${scope}
      and runner_profile_json#>>'{workspaceRebindPublication,sourceManifestSha256}' = ${source}
      and runner_profile_json#>>'{workspaceRebindPublication,manifestSha256}' = ${hash(manifest)}`);
  return rows.length === 1 && hash(await metadata(receiptPath(directory, id), 64 * 1024)) === rows[0]!.receipt;
}

/** Called only after verifying the old tree, the restore authority and the controller cursor.
 * The prior runner journal, provider homes, logs and history are copied as opaque bytes. */
export async function publishWorkspaceRebind(input: {
  db: Db; directory: string; scopeDigest: string; move: NativeWorkspaceRebind; manifest: NativeHarnessBackupManifest;
  rebuild: (root: string, moved: boolean) => Promise<NativeHarnessBackupManifest>;
}) {
  const { db, directory, scopeDigest, move, manifest } = input;
  const { runId, companyId, providerSessionId } = move;
  await assertWorkspaceWriter(db, companyId, runId, move.restored);
  const current = join(directory, "current");
  const bytes = await metadata(join(current, "manifest.json"), 1024 * 1024);
  const prior = await db.execute<{ publication: { sourceManifestSha256: string; manifestSha256: string; receiptSha256: string; at: string } | null }>(sql`
    select runner_profile_json->'workspaceRebindPublication' as publication from heartbeat_runs
    where id = ${runId} and company_id = ${companyId} and agent_id = ${move.agentId} and native_issue_id = ${move.issueId}
      and native_session_id = ${move.normalizedSessionId} and runner_instance_id = ${manifest.runnerInstanceId}
      and runner_profile_json->'workspaceRebind' = ${JSON.stringify(move)}::jsonb`);
  if (prior.length !== 1 || !uuid(runId) || !isDeepStrictEqual(JSON.parse(bytes.toString("utf8")), manifest)) unprovenWorkspaceMove();
  const recorded = prior[0]!.publication;
  if (recorded && recorded.manifestSha256 === hash(bytes)) {
    if (!await isWorkspaceReboundCopy(db, companyId, scopeDigest, current, bytes, recorded.sourceManifestSha256)) unprovenWorkspaceMove();
    return;
  }
  const sourceManifestSha256 = hash(bytes);
  if ((recorded && recorded.sourceManifestSha256 !== sourceManifestSha256) || manifest.providerKind !== "codex" ||
      manifest.driverKind !== "codex_app_server" || manifest.normalizedSessionId !== move.normalizedSessionId ||
      manifest.sourceProviderLeaseId !== move.saved.providerLeaseId ||
      (manifest.providerSessionIdentity as { providerSessionId?: string })?.providerSessionId !== providerSessionId) unprovenWorkspaceMove();
  const runner = JSON.parse((await metadata(join(current, "runner/runner-state.json"), 128 * 1024 * 1024)).toString("utf8"));
  const providerPath = "runner/codex-provider-state.json";
  const state = JSON.parse((await metadata(join(current, providerPath), 128 * 1024 * 1024)).toString("utf8"));
  if (runner.schema !== "paperclip.runner.durable.state.v1" || runner.lifecycle !== "suspended" || runner.runId !== move.sourceRunId ||
      runner.normalizedSessionId !== move.normalizedSessionId || runner.runnerInstanceId !== manifest.runnerInstanceId ||
      state.schema !== "paperclip.runner.codex-provider-state.v1" || state.config?.provider !== "codex" || state.config.driver !== "codex_app_server" ||
      state.threadId !== providerSessionId || state.activeProviderTurnId !== null || state.ambiguousTurnStartPending === true ||
      state.config.cwd !== move.old.workingDirectory) unprovenWorkspaceMove();
  const at = recorded?.at ?? new Date().toISOString();
  const receipt = canonicalNativeJson({ ...move, at, sourceManifestSha256, archive: `rebind-history/${runId}` });
  const pendingRoot = join(directory, `.pending-rebind-${randomUUID()}`);
  await cp(current, pendingRoot, { recursive: true, preserveTimestamps: true, verbatimSymlinks: true, force: false, errorOnExist: true });
  // Verify the copied tree before touching even the pending metadata.
  const { workspaceRebindRunId: _prior, ...base } = manifest;
  if (!isDeepStrictEqual(await input.rebuild(pendingRoot, false), base)) unprovenWorkspaceMove();
  const receipts = join(pendingRoot, "runner/workspace-rebindings");
  await mkdir(receipts, { recursive: true, mode: 0o700 });
  if (await realpath(receipts) !== receipts) unprovenWorkspaceMove();
  await writeFile(receiptPath(pendingRoot, runId), receipt, { mode: 0o600, flag: "wx", flush: true });
  state.config.cwd = move.next.workingDirectory;
  await writeFile(join(pendingRoot, providerPath), JSON.stringify(state), { flush: true });
  const next = JSON.stringify({ ...await input.rebuild(pendingRoot, true), workspaceRebindRunId: runId });
  await writeFile(join(pendingRoot, "manifest.json"), next, { flush: true });
  const publication = { at, scopeDigest, sourceManifestSha256, manifestSha256: hash(next), receiptSha256: hash(receipt) };
  if (recorded && !isDeepStrictEqual(recorded, publication)) unprovenWorkspaceMove();
  await db.transaction(async tx => {
    await assertWorkspaceWriter(tx, companyId, runId, move.restored, true);
    const rows = await tx.execute(sql`update heartbeat_runs set runner_profile_json =
      jsonb_set(runner_profile_json, '{workspaceRebindPublication}', ${JSON.stringify(publication)}::jsonb)
      where id = ${runId} and company_id = ${companyId} and status = 'running'
        and runner_profile_json->'workspaceRebind' = ${JSON.stringify(move)}::jsonb
        and (not (runner_profile_json ? 'workspaceRebindPublication') or runner_profile_json->'workspaceRebindPublication' = ${JSON.stringify(publication)}::jsonb)
        and exists (select from environment_leases where id = ${move.restored.leaseId} and heartbeat_run_id = ${runId}
          and company_id = ${companyId} and provider_lease_id = ${move.restored.providerLeaseId} and status = 'active') returning id`);
    if (rows.length !== 1 || !(await readFile(join(current, "manifest.json"))).equals(bytes)) unprovenWorkspaceMove();
    await publishNativeHarnessBackup({ db, companyId, scopeDigest, backupRoot: directory, pendingRoot, rebindRunId: runId });
  });
}
