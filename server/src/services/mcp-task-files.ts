// The files of a task that an MCP call may send (see mcp-file-uploads.ts): an attachment of the task itself, or a file in
// the work folder of the run that makes the call.

import { createWriteStream } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { recordUploadSpoolLimiter } from "./record-upload-spool-limiter.js";
import { and, eq, notInArray, sql } from "drizzle-orm";
import { agents, assets, companies, heartbeatRuns, issues, issueAttachments, type Db } from "@paperclipai/db";
import { DEFAULT_ATTACHMENT_CONTENT_TYPE, inferAttachmentContentTypeFromFilename } from "../attachment-types.js";
import { HttpError } from "../errors.js";
import { getStorageService } from "../storage/index.js";
import { McpFileUploadError, mcpFileFromDisk, type McpFileOpener, type McpLocalFile } from "./mcp-file-uploads.js";

/** Opens a file in the calling run's work folder. Present only while that run is the caller. */
export type RunWorkspaceFileOpener = (path: string, maxBytes: number, spoolLeaseToken?: string) => Promise<{
  filePath: string; filename: string; contentType: string; byteSize: number; spoolLeaseToken?: string; cleanup: () => Promise<void>;
}>;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function tooLarge(maxBytes: number) {
  return new McpFileUploadError(422, `The file is larger than this action allows (${Math.floor(maxBytes / (1024 * 1024))} MB).`, "mcp_file_too_large");
}

/** A named type wins over the generic one: an app may read the format from it. */
function contentTypeOf(name: string, known: string | null | undefined): string {
  return known && known !== DEFAULT_ATTACHMENT_CONTENT_TYPE ? known : inferAttachmentContentTypeFromFilename(name) ?? DEFAULT_ATTACHMENT_CONTENT_TYPE;
}

async function openTaskAttachment(db: Db, scope: { companyId: string; issueId: string | null }, attachmentId: string, maxBytes: number, spoolLeaseToken?: string): Promise<McpLocalFile> {
  const [asset] = scope.issueId && UUID.test(attachmentId) ? await db
    .select({ objectKey: assets.objectKey, byteSize: assets.byteSize, contentType: assets.contentType, name: assets.originalFilename })
    .from(issueAttachments)
    .innerJoin(assets, and(eq(assets.id, issueAttachments.assetId), eq(assets.companyId, scope.companyId)))
    .where(and(eq(issueAttachments.id, attachmentId), eq(issueAttachments.companyId, scope.companyId), eq(issueAttachments.issueId, scope.issueId)))
    .limit(1) : [];
  if (!asset) throw new McpFileUploadError(404, "This task has no attachment with that id. The action did not run.", "mcp_file_not_found");
  if (asset.byteSize > maxBytes) throw tooLarge(maxBytes);
  const name = asset.name ?? "attachment";
  // Snapshot once. A second storage read after validation could send different bytes.
  const lease = recordUploadSpoolLimiter.acquire(scope.companyId, spoolLeaseToken);
  let dir: string | undefined;
  const cleanup = async () => {
    try { if (dir) await rm(dir, { recursive: true, force: true }); }
    finally { lease.release(); }
  };
  try {
    dir = await mkdtemp(join(tmpdir(), "paperclip-app-file-"));
    const filePath = join(dir, "payload");
    const { stream } = await getStorageService().getObject(scope.companyId, asset.objectKey);
    let size = 0;
    await pipeline(stream, new Transform({
      transform(chunk: Buffer, _encoding, done) {
        size += chunk.length;
        if (size > asset.byteSize) return done(changedMcpFile());
        try { lease.recordBytes(chunk.length); }
        catch (error) { return done(error as Error); }
        done(null, chunk);
      },
    }), createWriteStream(filePath, { flags: "wx", mode: 0o600 }));
    if (size !== asset.byteSize) throw changedMcpFile();
    return mcpFileFromDisk({ filePath, name, byteSize: size, contentType: contentTypeOf(name, asset.contentType), cleanup, spoolLeaseToken: lease.token });
  } catch (error) {
    await cleanup();
    throw error;
  }
}

export function changedMcpFile() {
  return new McpFileUploadError(409, "The file changed. Request a new review. The action did not run.", "mcp_file_changed");
}

/**
 * Native turns have no adapter signal. Stop can already own the turn while its status
 * is still running. Keep the check narrow and active only for a live file call.
 */
export function watchMcpFileRun(db: Db, scope: { companyId: string; runId?: string | null; issueId?: string | null; agentId?: string | null },
  controller: AbortController, signals: Array<AbortSignal | undefined>) {
  let closed = false;
  let timer: NodeJS.Timeout | undefined;
  const stop = () => controller.abort(new McpFileUploadError(409,
    "The run stopped or lost access. The action did not run.", "mcp_file_stopped"));
  const check = async () => {
    controller.signal.throwIfAborted();
    if (!scope.runId || !scope.agentId || !scope.issueId) stop();
    else {
      const [live] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
        .innerJoin(companies, eq(companies.id, heartbeatRuns.companyId))
        .innerJoin(issues, and(eq(issues.id, scope.issueId), eq(issues.companyId, heartbeatRuns.companyId)))
        .where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId),
          eq(heartbeatRuns.agentId, scope.agentId), eq(heartbeatRuns.status, "running"),
          sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ?| array['personStop','personStopHeld','startupCancellation','cancellation','nativeCancellation'])`,
          sql`coalesce(${heartbeatRuns.resultJson} #>> '{executionCancellation,state}', '') not in ('requested','acknowledged')`,
          eq(companies.status, "active"), notInArray(agents.status, ["paused", "terminated", "pending_approval", "error"]),
          eq(issues.assigneeAgentId, scope.agentId), eq(issues.executionRunId, scope.runId),
          notInArray(issues.status, ["cancelled", "done", "paused"]))).limit(1);
      if (!live) stop();
    }
    controller.signal.throwIfAborted();
  };
  for (const signal of signals) {
    if (signal?.aborted) stop();
    else signal?.addEventListener("abort", stop, { once: true });
  }
  // No run-local event for a Stop on another server. One bounded, non-overlapping
  // check while a network operation is outstanding, including a stalled receiver.
  const schedule = () => {
    if (!closed && !controller.signal.aborted) timer = setTimeout(() => { void check().then(schedule, stop); }, 250);
  };
  schedule();
  return {
    check,
    close() {
      closed = true;
      clearTimeout(timer);
      for (const signal of signals) signal?.removeEventListener("abort", stop);
    },
  };
}

/** Opens what the agent named, for this session's own task and run only. */
export function mcpTaskFileOpener(db: Db, scope: { companyId: string; issueId: string | null }, openWorkspaceFile?: RunWorkspaceFileOpener): McpFileOpener {
  return async (handle, maxBytes, spoolLeaseToken) => {
    if ("attachmentId" in handle) return openTaskAttachment(db, scope, handle.attachmentId, maxBytes, spoolLeaseToken);
    if (!openWorkspaceFile) {
      throw new McpFileUploadError(422, "This call can't read a work folder. Attach the file to the task and name it with attachmentId. The action did not run.", "mcp_file_path_unavailable");
    }
    const file = await openWorkspaceFile(handle.path, maxBytes, spoolLeaseToken).catch((error: unknown) => {
      const code = error instanceof HttpError ? (error.details as { code?: unknown } | undefined)?.code : undefined;
      throw typeof code === "string" && code.endsWith("_too_large") ? tooLarge(maxBytes) : error;
    });
    if (file.byteSize > maxBytes) {
      await file.cleanup();
      throw tooLarge(maxBytes);
    }
    return mcpFileFromDisk({ ...file, name: file.filename, contentType: contentTypeOf(file.filename, file.contentType) });
  };
}
