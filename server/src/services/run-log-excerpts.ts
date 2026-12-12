import { createHash } from "node:crypto";
import { appendWithByteCap, MAX_EXCERPT_BYTES } from "@paperclipai/adapter-utils/server-utils";
import { HttpError } from "../errors.js";
import type { RunLogStore } from "./run-log-store.js";

export interface RunLogExcerptReference {
  attemptId: string;
  offset: number;
  sha256: string;
}

export const MAX_RUN_LOG_EXCERPT_READ_BYTES = 256 * 1024;

type RunLogExcerpts = { stdoutExcerpt: string; stderrExcerpt: string };
type ArchivedRunLog = {
  id: string;
  companyId: string;
  agentId: string;
  logStore: string | null;
  logRef: string | null;
  logBytes: number | null;
  logSha256: string | null;
  logExcerptRef?: RunLogExcerptReference | { attemptId: string } | null;
  contentDeletedAt?: string | Date | null;
  resultJson?: Record<string, unknown> | null;
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isSha256(value: unknown): value is string {
  return typeof value === "string" && value.length === 64 && /^[a-f0-9]{64}$/.test(value);
}

function isPathSegment(value: unknown): boolean {
  return typeof value === "string" && value.length > 0 && value !== "." && value !== ".." && !/[^a-zA-Z0-9._-]/.test(value);
}

function excerptsUnavailable() {
  return new HttpError(503, "Archived run log excerpts are unavailable", { code: "run_log_excerpts_unavailable" });
}

export function projectRunLogExcerpts(content: string, attemptId: string): RunLogExcerpts | null {
  if (!content.endsWith("\n")) return null;
  let stdoutExcerpt = "";
  let stderrExcerpt = "";
  try {
    for (const line of content.slice(0, -1).split("\n")) {
      const record: unknown = JSON.parse(line);
      if (!isRecord(record) || typeof record.attemptId !== "string" || !record.attemptId ||
          typeof record.chunk !== "string" ||
          (record.stream !== "stdout" && record.stream !== "stderr" && record.stream !== "system")) {
        return null;
      }
      if (record.attemptId !== attemptId) continue;
      if (record.stream === "stdout") stdoutExcerpt = appendWithByteCap(stdoutExcerpt, record.chunk, MAX_EXCERPT_BYTES);
      if (record.stream === "stderr") stderrExcerpt = appendWithByteCap(stderrExcerpt, record.chunk, MAX_EXCERPT_BYTES);
    }
  } catch {
    return null;
  }
  return stdoutExcerpt || stderrExcerpt ? { stdoutExcerpt, stderrExcerpt } : null;
}

export async function readArchivedRunLogExcerpts(
  run: ArchivedRunLog,
  { store, signal }: { store?: Pick<RunLogStore, "read">; signal?: AbortSignal } = {},
): Promise<RunLogExcerpts | null> {
  if (run.contentDeletedAt != null || run.resultJson?.contentDeletedAt != null) return null;

  const ref: unknown = run.logExcerptRef;
  if (ref == null) return null;
  if (!isRecord(ref) || typeof ref.attemptId !== "string" || !ref.attemptId) throw excerptsUnavailable();
  if (Object.keys(ref).length === 1 && Object.hasOwn(ref, "attemptId")) return null;

  const { attemptId, offset, sha256 } = ref;
  const { companyId, agentId, id, logBytes, logSha256 } = run;
  if (![companyId, agentId, id].every(isPathSegment)) throw excerptsUnavailable();
  const logRef = `${companyId}/${agentId}/${id}`;
  if (run.logStore !== "s3_segments" || run.logRef !== logRef ||
      typeof logBytes !== "number" || !Number.isSafeInteger(logBytes) ||
      typeof offset !== "number" || !Number.isSafeInteger(offset) || offset < 0 || offset >= logBytes ||
      !isSha256(logSha256) || !isSha256(sha256) || (offset === 0 && sha256 !== logSha256)) {
    throw excerptsUnavailable();
  }
  const limitBytes = logBytes - offset;
  if (limitBytes > MAX_RUN_LOG_EXCERPT_READ_BYTES) throw excerptsUnavailable();

  try {
    signal?.throwIfAborted();
    const reader = store ?? (await import("./run-log-store.js")).getRunLogStore();
    signal?.throwIfAborted();
    const { content, nextOffset } = await reader.read({ store: "s3_segments", logRef, attemptId }, {
      offset, limitBytes, requireSealedBytes: logBytes, ...(signal ? { signal } : {}),
    });
    signal?.throwIfAborted();
    if (nextOffset === undefined && Buffer.byteLength(content, "utf8") === limitBytes &&
        createHash("sha256").update(content, "utf8").digest("hex") === sha256) {
      const excerpts = projectRunLogExcerpts(content, attemptId);
      if (excerpts) return excerpts;
    }
  } catch {
    throw excerptsUnavailable();
  }
  throw excerptsUnavailable();
}
