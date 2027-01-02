import { createHash, randomInt, randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, executionWorkspaceSnapshots, heartbeatRuns, issues, projects, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { loadDirectSaveSigningKey, loadDirectWorkspaceSaves, type DirectWorkspaceSaveConfig } from "../storage/config.js";
import { isStorageUnavailableError, storageOutageWaitFor, waitOutStorageOutages } from "../storage/storage-unavailable.js";
import { collectStorageRequestStats, newStorageRequestStats } from "../storage/request-stats.js";
import type { AnnouncedPart, StorageService } from "../storage/types.js";
import { instanceSettingsService } from "./instance-settings.js";
import { workspaceArchiveFormat } from "./remote-workspace-archive-io.js";
import { beginDirectUpload, enterDirectUpload, recordDirectUpload, type DirectUpload, type SavedArchiveList,
  type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";
import { currentPackingProgram, fitsPrivateInput, runDirectSaveStep, type CapturedWorkspaceReceipt, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import type { DirectStopped } from "./remote-workspace-direct-program.js";

/**
 * Large folders go from the agent's computer straight into the store. The server hands out a permission for exactly one
 * object and asks the store what arrived; the bytes never pass it. The saved file has the format that the server writes
 * itself, so every reader stays as it is, and switching this off is the whole way back.
 *
 * Every refusal and failure here ends in the ordinary save, except one: while the store itself is down, the ordinary save
 * would only carry the same bytes through the server to the same closed door. The save then waits for the store, and
 * ends as unavailable if it stays away. The archive stays on the agent's computer for the retry.
 */
const PERMISSION_SECONDS = 300;
/** One save in this many is opened and compared; so is one "nothing changed" in this many. */
const SAMPLE = 20;
const EVERY_SAVE_FOR_MS = 24 * 3_600_000;
const UNREACHABLE_FOR_MS = 30 * 60_000;
const SECOND_TRY_WITHIN_MS = 120_000;
const NO_ANSWER = "no_answer";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Fallback = { step: "seal" | "permission" | "upload" | "store"; reason: string; status?: number; detail?: string };
export type DirectSaveTiming = { sealMs?: number; sendMs?: number; sends?: number; fallback?: string };

/**
 * What this process knows about the direct saves of a database. It reads them once, when the first direct save is asked
 * for, because no index leads to them; later it keeps up with what it does itself and with what the checker tells it.
 */
type Known = { first: Set<string>; packerSince: number | null; closed: Set<string> };
const known = new WeakMap<object, Promise<Known>>();
const unreachable = new Map<string, number>();

async function readKnown(db: Db, companyIds: string[]): Promise<Known> {
  const packer = currentPackingProgram(), mark = sql`${executionWorkspaceSnapshots.metadata}->'directSave'`;
  const rows = await db.select({ companyId: executionWorkspaceSnapshots.companyId, packer: sql<string>`${mark}->>'packer'`,
    since: sql<Date>`min(${executionWorkspaceSnapshots.createdAt})`, failed: sql<boolean>`bool_or(${mark}->'check'->>'state' = 'failed')` })
    .from(executionWorkspaceSnapshots).where(and(inArray(executionWorkspaceSnapshots.companyId, companyIds), sql`${executionWorkspaceSnapshots.metadata} ? 'directSave'`))
    .groupBy(executionWorkspaceSnapshots.companyId, sql`${mark}->>'packer'`);
  const current = rows.filter(row => row.packer === packer);
  return { first: new Set(rows.map(row => row.companyId)), closed: new Set(current.flatMap(row => row.failed ? [row.companyId] : [])),
    packerSince: current.length ? Math.min(...current.map(row => new Date(row.since).getTime())) : null };
}

function knownFor(db: Db, companyIds: string[]): Promise<Known> {
  let value = known.get(db);
  if (!value) {
    value = readKnown(db, companyIds);
    value.catch(() => { if (known.get(db) === value) known.delete(db); });
    known.set(db, value);
  }
  return value;
}

/** Forgets what this process knows, so that the next direct save reads it anew. The checker calls it when a save was bad. */
export function forgetDirectSaves(db: Db) { known.delete(db); }

/**
 * Whether this is one of the named agents, and one with a way to the internet. An agent without one keeps the ordinary save. The store's address serves many other customers too:
 * who may reach it can put things into a stranger's store, with that stranger's permission.
 */
async function networkOpen(db: Db, config: DirectWorkspaceSaveConfig, companyId: string, runId: string): Promise<boolean> {
  if (process.env.PAPERCLIP_RUNNER_NETWORK_ACCESS === "disabled") return false;
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, policy: sql<Record<string, unknown> | null>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`, permissions: agents.permissions })
    .from(heartbeatRuns).innerJoin(agents, eq(agents.id, heartbeatRuns.agentId)).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  if (!run || config.agentIds !== "all" && !config.agentIds.includes(run.agentId)) return false;
  // Run preparation opens the network for the standard trust preset only, and keeps any other on the run.
  const presets = [run.policy?.trustPreset, (run.policy?.authorizationPolicy as { trustPreset?: unknown } | undefined)?.trustPreset,
    (run.permissions as { trustPreset?: unknown } | null)?.trustPreset];
  return presets.every(preset => preset === undefined || preset === null || preset === "standard");
}

/** A chat with a person, a private task, and a task of a private project. A save without a task counts as one too. */
async function taskAllows(db: Db, config: DirectWorkspaceSaveConfig, companyId: string, issueId: string | null): Promise<boolean> {
  const [task] = issueId ? await db.select({ person: issues.conversationUserId, visibility: issues.visibility, privacyRoot: issues.privacyRootIssueId,
    projectId: issues.projectId, project: projects.visibility }).from(issues).leftJoin(projects, eq(projects.id, issues.projectId))
    .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))) : [];
  if (!task) return config.personal && !config.excludedProjectIds.length;
  if (task.projectId && config.excludedProjectIds.includes(task.projectId)) return false;
  return config.personal || !task.person && !task.privacyRoot && task.visibility === "open" && (task.project ?? "open") === "open";
}

/** The switch: an instance setting, read from the database each time, so that off counts on every server with the next step. */
async function switchedOn(db: Db): Promise<boolean> {
  return (await instanceSettingsService(db).getExperimentalReadOnly()).directWorkspaceSavesEnabled === true;
}

export type DirectSave = {
  /** Sends the archive, or returns null: then the save goes its ordinary way. */
  send(receipt: CapturedWorkspaceReceipt, sandboxArchive: string): Promise<{ saved: WorkspaceSnapshotRef; list: SavedArchiveList } | null>;
  /** Whether this "nothing changed" is one of those that are proved by packing the folder in full. */
  proveUnchanged(): boolean;
  timing: DirectSaveTiming;
};

/** The direct way for one save, or null where it isn't open. */
export async function directSaveFor(input: {
  db: Db; storage: StorageService; companyId: string; workspaceId: string; snapshotId: string; runId: string; issueId: string | null; target: RemoteWorkspaceTarget;
  /** The agent's computer, which stays the same over many turns. */
  computerId: string;
  assertOwned: () => Promise<void>; assertWriter: (tx: Transaction) => Promise<void>; config?: DirectWorkspaceSaveConfig;
  /** For tests. */
  sample?: () => boolean; permissionSeconds?: number;
}): Promise<DirectSave | null> {
  const config = input.config ?? loadDirectWorkspaceSaves(), { db, storage, target } = input, signWith = loadDirectSaveSigningKey();
  if (!config.companyIds.includes(input.companyId.toLowerCase()) || target.transport !== "sandbox"
    || target.privateCommandInput !== true || !signWith) return null;
  if (!storage.directStore || !config.stores.includes(storage.directStore.toLowerCase()) || !storage.presignPutObject) return null;
  if (!await switchedOn(db) || !await networkOpen(db, config, input.companyId, input.runId) || !await taskAllows(db, config, input.companyId, input.issueId)) return null;
  const facts = await knownFor(db, config.companyIds);
  if (facts.closed.has(input.companyId)) return null;
  const sample = input.sample ?? (() => randomInt(SAMPLE) === 0), timing: DirectSaveTiming = {};

  const send: DirectSave["send"] = async (receipt, sandboxArchive) => {
    if (receipt.byteSize <= config.minBytes || receipt.byteSize > config.maxBytes || (unreachable.get(input.computerId) ?? 0) > Date.now()) return null;
    const giveUp = (fallback: Fallback) => {
      timing.fallback = fallback.reason;
      logger.info({ code: "direct_save_fallback", snapshotId: input.snapshotId, companyId: input.companyId, ...fallback }, "A large folder is saved through the server");
      return null;
    };
    const stopped = (step: Fallback["step"], answer: DirectStopped) => {
      // The settings said that the input is private, and it wasn't. Nothing was sent under that key. Somebody has to look.
      if (answer.reason === "input_not_private") {
        unreachable.set(input.computerId, Date.now() + UNREACHABLE_FOR_MS);
        logger.error({ page: true, code: "direct_save_input_not_private", companyId: input.companyId, workspaceId: input.workspaceId }, "A sandbox provider handed over the input of a direct save in a readable file");
      }
      return giveUp({ step, reason: answer.reason,
      ...(answer.status ? { status: answer.status } : {}), ...(answer.code ? { detail: answer.code } : {}) });
    };
    await input.assertOwned();
    const upload = await beginDirectUpload(db, input);
    if (!upload) return null;
    const { key, identity } = upload, secret = { key: key.toString("base64"), iv: upload.iv.toString("base64"), head: upload.head.toString("base64") };
    try {
      let started = performance.now();
      const sealed = await runDirectSaveStep(target, { step: "seal", archive: sandboxArchive, byteSize: receipt.byteSize, sha256: receipt.sha256,
        ...secret, aad: upload.aad.toString("base64"), partBytes: config.partBytes }).catch(unanswered);
      timing.sealMs = Math.round(performance.now() - started);
      if (!sealed.ok) return stopped("seal", sealed);
      if (!await switchedOn(db)) return giveUp({ step: "permission", reason: "switched_off" });
      const format = workspaceArchiveFormat(Buffer.from(sealed.archiveHead, "base64"));
      if (!format || sealed.byteSize !== upload.head.length + receipt.byteSize + 16 || !wholeFile(sealed.parts, sealed.byteSize, config.partBytes)) return giveUp({ step: "seal", reason: "answer_invalid" });

      const objectKey = `${identity.companyId}/workspace-snapshots/${identity.workspaceId}/${identity.id}/${randomUUID()}.pcws`;
      const contentType = "application/octet-stream", several = sealed.parts.length > 1;
      const announced: AnnouncedPart[] = sealed.parts.map((part, index) => ({ partNumber: index + 1, byteSize: part.end - part.start,
        md5: Buffer.from(part.md5, "base64").toString("hex") }));
      let uploadId: string | undefined;
      if (several) {
        if (!storage.createPartUpload || !storage.uploadedParts) return giveUp({ step: "permission", reason: "parts_unsupported" });
        uploadId = await outlast(() => storage.createPartUpload!(identity.companyId, objectKey, { contentType })).catch(onlyOutages);
        if (!uploadId) return giveUp({ step: "permission", reason: "parts_refused" });
      }
      const check = !facts.first.has(identity.companyId) || facts.packerSince === null || Date.now() - facts.packerSince < EVERY_SAVE_FOR_MS || sample();
      const direct: DirectUpload = { packer: currentPackingProgram(), check,
        etag: several ? `${createHash("md5").update(Buffer.concat(announced.map(part => Buffer.from(part.md5, "hex")))).digest("hex")}-${announced.length}` : announced[0]!.md5,
        ...(uploadId ? { upload: { id: uploadId, parts: announced } } : {}) };
      // The row names the object before anybody may send it. This is also where a turn that lost its folder is refused.
      await recordDirectUpload(db, { identity, key, objectKey, direct, assertWriter: input.assertWriter,
        archive: { sha256: receipt.sha256, byteSize: receipt.byteSize, manifestDigest: receipt.manifestDigest, format },
        sealed: { sha256: sealed.sha256, byteSize: sealed.byteSize } });

      started = performance.now();
      let missing = announced, last: DirectStopped | null = null;
      // Twice, and as often again as parts arrive: a long upload outlives its permissions.
      for (let failures = 0; failures < 2;) {
        if (timing.sends) {
          await input.assertOwned();
          await db.transaction(input.assertWriter);
          if (!await switchedOn(db)) return giveUp({ step: "permission", reason: "switched_off" });
        }
        const parts = await Promise.all(missing.map(async part => {
          const bytes = sealed.parts[part.partNumber - 1]!;
          const permission = await storage.presignPutObject!(identity.companyId, objectKey, { expiresInSeconds: input.permissionSeconds ?? PERMISSION_SECONDS,
            contentType, contentLength: part.byteSize, contentMd5: bytes.md5, signWith, ...(uploadId ? { part: { uploadId, partNumber: part.partNumber } } : {}) });
          return { number: part.partNumber, start: bytes.start, end: bytes.end, url: permission.url, headers: permission.headers };
        })).catch(onlyOutages);
        if (!parts) return giveUp({ step: "permission", reason: "not_signed" });
        timing.sends = (timing.sends ?? 0) + 1;
        // As many parts as go in privately with one command. The rest gets its permissions in the next round.
        const order = { step: "send" as const, archive: sandboxArchive, byteSize: receipt.byteSize, ...secret, tag: sealed.tag, parts };
        while (parts.length > 1 && !fitsPrivateInput(order)) parts.pop();
        const answer = await runDirectSaveStep(target, order).catch(unanswered);
        timing.sendMs = Math.round(performance.now() - started);
        last = answer.ok ? null : answer;
        // Whatever the computer says, only the store's own answer counts. While the store is down, this waits for it.
        const asked = newStorageRequestStats();
        const entered = await collectStorageRequestStats(asked, () => enterDirectUpload({ db, storage, companyId: identity.companyId,
          workspaceId: identity.workspaceId, snapshotId: identity.id }));
        if (entered) {
          facts.first.add(identity.companyId);
          facts.packerSince ??= Date.now();
          return entered;
        }
        if (uploadId) {
          const arrived = await outlast(() => storage.uploadedParts!(identity.companyId, objectKey, { uploadId, parts: announced }));
          if (!arrived) break;
          const left = announced.filter(part => !arrived.has(part.partNumber));
          failures = left.length < missing.length ? 0 : failures + 1;
          if (!left.length) break;
          missing = left;
        } else failures++;
        // The store answered the server at once, so it's the computer that has no way to it. It isn't asked again at the end of
        // every turn. Had the server to wait for the store as well, the computer tries once more.
        if (last?.reason === "unreachable" && !asked.backoffMs && !asked.retryDelayMs) {
          for (const [other, until] of unreachable) if (until <= Date.now()) unreachable.delete(other);
          unreachable.set(input.computerId, Date.now() + UNREACHABLE_FOR_MS);
          break;
        }
        // A folder that changes, a computer that doesn't answer and a long first try are no reason to make the turn wait again.
        if (last?.reason === "archive_changed" || last?.reason === "input_not_private" || last?.code === NO_ANSWER || failures && performance.now() - started > SECOND_TRY_WITHIN_MS) break;
      }
      // What was sent stays named on the row, and the clean-up takes it with the row. Nothing is deleted here: another
      // server can be about to enter it.
      return last ? stopped("upload", last) : giveUp({ step: "store", reason: "not_arrived" });
    } catch (error) {
      // A turn that is over, and a save that another server finished, end here as they do in the ordinary save.
      if (isStorageUnavailableError(error)) timing.fallback = "store_unavailable";
      throw error;
    } finally { key.fill(0); }
  };
  return { send, proveUnchanged: sample, timing };
}

const outlast = <T>(work: () => Promise<T>) => waitOutStorageOutages(() => storageOutageWaitFor("saving the workspace", work));
/** Without a permission the save goes its ordinary way, but not into a store that is down. */
function onlyOutages(error: unknown): undefined { if (isStorageUnavailableError(error)) throw error; }

/** A command that gave no answer at all: the provider's own failure. Its text stays out of the log. */
function unanswered(): DirectStopped { return { ok: false, reason: "failed", code: NO_ANSWER }; }

/** The announced parts are the whole file, in order, each of the agreed size. */
function wholeFile(parts: Array<{ start: number; end: number }>, byteSize: number, partBytes: number) {
  return parts.length === Math.ceil(byteSize / partBytes) && parts.every((part, index) => part.start === index * partBytes
    && part.end === Math.min(byteSize, (index + 1) * partBytes));
}

/**
 * How many entries of the folder a wrong "nothing changed" missed: entries that were added, removed or changed in the full
 * list. A repository's index doesn't count, because it also holds the times of files that didn't change.
 */
export function missedChanges(claimed: Buffer, full: Buffer): number {
  const read = (manifest: Buffer) => new Map((JSON.parse(manifest.toString("utf8")) as { entries: Array<{ path: string }> }).entries
    .filter(entry => !/(?:^|\/)\.git\/(?:index|sharedindex\.[a-f0-9]+)$/.test(entry.path)).map(entry => [entry.path, JSON.stringify(entry)]));
  const before = read(claimed), after = read(full);
  return [...after].filter(([path, entry]) => before.get(path) !== entry).length + [...before.keys()].filter(path => !after.has(path)).length;
}
